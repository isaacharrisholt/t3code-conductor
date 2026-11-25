// Package conformance checks values against T3 Code's wire contracts for every supported
// client version, so a field the gateway gets wrong for any of them fails a test instead of a
// client. Only tests import it.
package conformance

import (
	"bytes"
	"compress/gzip"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed *.json.gz
var files embed.FS

type document struct {
	Schema struct {
		Properties map[string]json.RawMessage `json:"properties"`
	} `json:"schema"`
	Definitions map[string]json.RawMessage `json:"definitions"`
}

type version struct {
	tag string
	doc document
}

var (
	once     sync.Once
	versions []version
	loadErr  error
	mu       sync.Mutex
	compiled = map[string]*jsonschema.Schema{}
)

func load() {
	entries, err := files.ReadDir(".")
	if err != nil {
		loadErr = err
		return
	}
	for _, entry := range entries {
		raw, err := files.ReadFile(entry.Name())
		if err != nil {
			loadErr = err
			return
		}
		r, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			loadErr = err
			return
		}
		data, err := io.ReadAll(r)
		if err != nil {
			loadErr = err
			return
		}
		v := version{tag: strings.TrimSuffix(path.Base(entry.Name()), ".json.gz")}
		if err := json.Unmarshal(data, &v.doc); err != nil {
			loadErr = err
			return
		}
		versions = append(versions, v)
	}
}

// Check validates a value against one schema, named as the dump script names them
// ("rpc:<method>:success", "rpc:<method>:error", "http:<group>.<endpoint>:success" or
// "schema:<ExportName>"), in every supported T3 Code version that has it.
func Check(key string, value any) error {
	once.Do(load)
	if loadErr != nil {
		return loadErr
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	found := false
	var failures []error
	for _, v := range versions {
		schema, ok, err := compile(v, key)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		found = true
		instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			return err
		}
		if err := schema.Validate(instance); err != nil {
			failures = append(failures, fmt.Errorf("T3 Code %s, %s: %w", v.tag, key, err))
		}
	}
	if !found {
		return fmt.Errorf("no supported T3 Code version has a schema named %q", key)
	}
	return errors.Join(failures...)
}

func compile(v version, key string) (*jsonschema.Schema, bool, error) {
	mu.Lock()
	defer mu.Unlock()
	cacheKey := v.tag + "\x00" + key
	if s, ok := compiled[cacheKey]; ok {
		return s, true, nil
	}
	root, ok := v.doc.Schema.Properties[key]
	if !ok {
		return nil, false, nil
	}
	var schema map[string]any
	if err := json.Unmarshal(root, &schema); err != nil {
		return nil, false, err
	}
	defs := map[string]any{}
	for name, def := range v.doc.Definitions {
		var d any
		if err := json.Unmarshal(def, &d); err != nil {
			return nil, false, err
		}
		defs[name] = d
	}
	schema["$defs"] = defs
	schema["$schema"] = "https://json-schema.org/draft/2020-12/schema"
	tolerateUnknownArrayItems(schema)
	c := jsonschema.NewCompiler()
	resource := "mem://contracts/" + url.PathEscape(v.tag) + "/" + url.PathEscape(key) + ".json"
	if err := c.AddResource(resource, schema); err != nil {
		return nil, false, err
	}
	s, err := c.Compile(resource)
	if err != nil {
		return nil, false, err
	}
	compiled[cacheKey] = s
	return s, true, nil
}

// tolerateUnknownArrayItems mirrors T3's ForwardCompatibleArray, which a JSON Schema cannot
// express: such an array of literals drops items it does not know instead of failing. The
// export shows its items as "one of these strings, or null", so those arrays accept any string.
func tolerateUnknownArrayItems(node any) {
	switch n := node.(type) {
	case []any:
		for _, child := range n {
			tolerateUnknownArrayItems(child)
		}
	case map[string]any:
		for _, child := range n {
			tolerateUnknownArrayItems(child)
		}
		if n["type"] != "array" {
			return
		}
		items, ok := n["items"].(map[string]any)
		if !ok {
			return
		}
		alternatives, ok := items["anyOf"].([]any)
		if !ok || len(alternatives) != 2 {
			return
		}
		literals, null := false, false
		for _, alt := range alternatives {
			a, _ := alt.(map[string]any)
			switch {
			case a["type"] == "null":
				null = true
			case a["type"] == "string" && a["enum"] != nil:
				literals = true
			}
		}
		if literals && null {
			items["anyOf"] = append(alternatives, map[string]any{"type": "string"})
		}
	}
}
