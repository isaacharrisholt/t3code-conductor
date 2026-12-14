// Package catalogue reads public model metadata. Only Conductor decides which
// models can be launched. T3 and Codex supply names, order and per-model options.
package catalogue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

const (
	specURL     = conductor.DefaultBaseURL + "/v0/openapi.json"
	manifestURL = "https://raw.githubusercontent.com/pingdotgg/t3code/main/apps/server/src/provider/model-manifest.json"
	codexURL    = "https://raw.githubusercontent.com/openai/codex/main/codex-rs/models-manager/models.json"
)

// Each Conductor agent has its own instance on T3's matching built-in driver.
type Provider struct {
	Name, InstanceID, Driver, Label string
}

var Providers = []Provider{
	{"claude", "conductor-claude", "claudeAgent", "Claude"},
	{"codex", "conductor-codex", "codex", "Codex"},
	{"cursor", "conductor-cursor", "cursor", "Cursor"},
	{"antigravity", "conductor-antigravity", "antigravity", "Antigravity"},
}

type Sources struct {
	Conductor     map[string]Agent
	T3            []Model
	DefaultClaude string
	Codex         []Model
}

type Agent struct {
	Models, Efforts, Fast []string
}

type Model struct {
	Slug           string
	Name           string `json:",omitempty"`
	Legacy         bool   `json:",omitempty"`
	Efforts        []string
	DefaultEffort  string `json:",omitempty"`
	DefaultContext string `json:",omitempty"`
}

// Refresh keeps the last good data for each source independently. These are
// public documents, fetched without the Conductor client's credentials.
func (s *Sources) Refresh(ctx context.Context, client *http.Client) error {
	var failures []error
	for _, source := range []struct {
		url  string
		read func([]byte) error
	}{{specURL, s.readSpec}, {manifestURL, s.readManifest}, {codexURL, s.readCodex}} {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := fetch(ctx, client, source.url, source.read); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", source.url, err))
		}
	}
	return errors.Join(failures...)
}

func fetch(ctx context.Context, client *http.Client, url string, read func([]byte) error) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "t3code-conductor")
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New(res.Status)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if err != nil {
		return err
	}
	return read(data)
}

// Conductor's schema only says "string". The lists live in the description
// of session.create, separated by semicolons. Never turn prose (e.g. Muse's
// account-specific list) into model ids or install a partial parse.
func (s *Sources) readSpec(data []byte) error {
	var spec struct {
		Paths map[string]struct{ Post struct{ Description string } }
	}
	if err := json.Unmarshal(data, &spec); err != nil {
		return err
	}
	desc := spec.Paths["/v0/sessions"].Post.Description
	models := lists(desc, "Accepted model ids by agent")
	efforts := lists(desc, "Accepted effort levels by agent")
	fast := lists(desc, "Models accepting fastMode by agent")
	agents := map[string]Agent{}
	seen := map[string]bool{}
	for _, provider := range Providers {
		name := provider.Name
		a := Agent{Models: models[name], Efforts: efforts[name], Fast: fast[name]}
		if len(a.Models) == 0 || (name != "antigravity" && (len(a.Efforts) == 0 || len(a.Fast) == 0)) {
			return fmt.Errorf("incomplete Conductor model description for %s", name)
		}
		for _, id := range a.Models {
			if seen[id] {
				return fmt.Errorf("ambiguous Conductor model %q", id)
			}
			seen[id] = true
		}
		for _, id := range a.Fast {
			if !slices.Contains(a.Models, id) {
				return fmt.Errorf("unknown fast model %q", id)
			}
		}
		agents[name] = a
	}
	s.Conductor = agents
	return nil
}

var idPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

func lists(description, heading string) map[string][]string {
	_, section, ok := strings.Cut(description, heading+" — ")
	if !ok {
		return nil
	}
	section, _, _ = strings.Cut(section, " — ")
	out := map[string][]string{}
	for part := range strings.SplitSeq(section, ";") {
		name, values, ok := strings.Cut(strings.TrimSpace(part), ": ")
		if !ok {
			continue
		}
		values, _, _ = strings.Cut(values, ". ")
		if len(out[name]) > 0 {
			continue
		}
		if name == "antigravity" {
			if _, ids, ok := strings.Cut(values, "among "); ok {
				values = ids
			}
		}
		for value := range strings.SplitSeq(strings.TrimSuffix(values, "."), ",") {
			id := strings.TrimSpace(value)
			if !idPattern.MatchString(id) {
				delete(out, name)
				break
			}
			out[name] = append(out[name], id)
		}
	}
	return out
}

func (s *Sources) readManifest(data []byte) error {
	var manifest struct {
		Version   int
		Providers map[string]struct {
			Defaults struct{ Chat string }
			Models   []struct{ Slug, Name, Profile, Status string }
			Profiles map[string]struct{ Capabilities t3.ModelCapabilities }
		}
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return err
	}
	chat := manifest.Providers["claudeAgent"].Defaults.Chat
	if manifest.Version != 1 || chat == "" {
		return errors.New("unrecognised T3 model manifest")
	}
	var models []Model
	for _, provider := range Providers {
		p := manifest.Providers[provider.Driver]
		for _, entry := range p.Models {
			m := Model{Slug: entry.Slug, Name: entry.Name, Legacy: entry.Status == "legacy"}
			if strings.TrimSpace(m.Name) == "" || m.Slug == "" {
				return errors.New("missing T3 model name or slug")
			}
			if entry.Profile != "" {
				profile, ok := p.Profiles[entry.Profile]
				if !ok {
					return fmt.Errorf("missing T3 profile for %s", entry.Slug)
				}
				m.Efforts = []string{}
				for _, d := range profile.Capabilities.OptionDescriptors {
					if d.ID == "contextWindow" {
						for _, opt := range d.Options {
							if opt.IsDefault {
								m.DefaultContext = opt.ID
							}
						}
					}
					if d.ID != "effort" {
						continue
					}
					for _, opt := range d.Options {
						m.Efforts = append(m.Efforts, opt.ID)
						if opt.IsDefault {
							m.DefaultEffort = opt.ID
						}
					}
				}
			}
			models = append(models, m)
		}
	}
	if !slices.ContainsFunc(models, func(m Model) bool { return m.Slug == chat }) {
		return errors.New("missing T3 default model")
	}
	s.T3, s.DefaultClaude = models, chat
	return nil
}

func (s *Sources) readCodex(data []byte) error {
	var catalog struct {
		Models []struct {
			Slug    string
			Default string                    `json:"default_reasoning_level"`
			Levels  []struct{ Effort string } `json:"supported_reasoning_levels"`
		}
	}
	if err := json.Unmarshal(data, &catalog); err != nil {
		return err
	}
	var models []Model
	for _, entry := range catalog.Models {
		if len(entry.Levels) == 0 || entry.Slug == "" {
			continue
		}
		m := Model{Slug: entry.Slug, DefaultEffort: entry.Default}
		for _, level := range entry.Levels {
			m.Efforts = append(m.Efforts, level.Effort)
		}
		models = append(models, m)
	}
	if len(models) == 0 {
		return errors.New("empty Codex model catalogue")
	}
	s.Codex = models
	return nil
}
