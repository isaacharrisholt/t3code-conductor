// Package conformance checks values against T3 Code's wire contracts at the pinned tag, so a
// field the gateway gets wrong fails a test instead of a client. Only tests import it.
package conformance

import (
	"bytes"
	"compress/gzip"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed schemas.json.gz
var schemasGz []byte

type document struct {
	Schema struct {
		Properties map[string]json.RawMessage `json:"properties"`
	} `json:"schema"`
	Definitions map[string]json.RawMessage `json:"definitions"`
}

var (
	once     sync.Once
	doc      document
	loadErr  error
	mu       sync.Mutex
	compiled = map[string]*jsonschema.Schema{}
)

func load() {
	r, err := gzip.NewReader(bytes.NewReader(schemasGz))
	if err != nil {
		loadErr = err
		return
	}
	raw, err := io.ReadAll(r)
	if err != nil {
		loadErr = err
		return
	}
	loadErr = json.Unmarshal(raw, &doc)
}

// Check validates a value against one schema of the document, named as the dump script names
// them: "rpc:<method>:success", "rpc:<method>:error", "http:<group>.<endpoint>:success" or
// "schema:<ExportName>".
func Check(key string, value any) error {
	once.Do(load)
	if loadErr != nil {
		return loadErr
	}
	schema, err := compile(key)
	if err != nil {
		return err
	}
	// Round-trip through JSON so the value is what a client would decode.
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	if err := schema.Validate(instance); err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	return nil
}

func compile(key string) (*jsonschema.Schema, error) {
	mu.Lock()
	defer mu.Unlock()
	if s, ok := compiled[key]; ok {
		return s, nil
	}
	root, ok := doc.Schema.Properties[key]
	if !ok {
		return nil, fmt.Errorf("no schema named %q", key)
	}
	var schema map[string]any
	if err := json.Unmarshal(root, &schema); err != nil {
		return nil, err
	}
	defs := map[string]any{}
	for name, def := range doc.Definitions {
		var v any
		if err := json.Unmarshal(def, &v); err != nil {
			return nil, err
		}
		defs[name] = v
	}
	schema["$defs"] = defs
	schema["$schema"] = "https://json-schema.org/draft/2020-12/schema"
	c := jsonschema.NewCompiler()
	resource := "mem://contracts/" + url.PathEscape(key) + ".json"
	if err := c.AddResource(resource, schema); err != nil {
		return nil, err
	}
	s, err := c.Compile(resource)
	if err != nil {
		return nil, err
	}
	compiled[key] = s
	return s, nil
}
