package gateway

import (
	"context"
	_ "embed"
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/catalogue"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

//go:generate go run ../../tools/model-snapshot
//go:embed models.json
var bundledModels []byte

type model struct {
	t3.Model
	agent catalogue.Provider
	// Conductor gives some Claude models two ids for the same T3 slug.
	id, longID string
}

type modelCatalogue struct {
	models           map[string]*model // by T3 slug
	order            []string
	defaultSelection t3.ModelSelection
}

func bundledSources() catalogue.Sources {
	var sources catalogue.Sources
	if err := json.Unmarshal(bundledModels, &sources); err != nil {
		panic(err)
	}
	return sources
}

var initialCatalogue = buildCatalogue(bundledSources())

func (h *Hub) refreshModels(ctx context.Context) {
	sources := bundledSources()
	for {
		delay := time.Hour
		if err := sources.Refresh(ctx, http.DefaultClient); err != nil && ctx.Err() == nil {
			h.log.Warn("keeping previous model data for unavailable sources", "error", err)
			delay = 5 * time.Minute
		}
		if ctx.Err() != nil {
			return
		}
		h.setCatalogue(buildCatalogue(sources))
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (h *Hub) setCatalogue(next *modelCatalogue) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !reflect.DeepEqual(h.catalogue, next) {
		h.catalogue = next
		h.publishLocked()
		h.configChanged()
	}
}

// Claude's context length is an option in T3. A fixed 1M window needs no
// option at all. Other agents already use their T3 model ids.
func claudeSlug(id string) string {
	return "claude-" + strings.TrimSuffix(strings.TrimPrefix(id, "claude-"), "-1m")
}

func buildCatalogue(s catalogue.Sources) *modelCatalogue {
	c := &modelCatalogue{models: map[string]*model{}}
	metadata := map[string]catalogue.Model{}
	rank := map[string]int{}
	for _, info := range s.T3 {
		metadata[info.Slug] = info
		rank[info.Slug] = len(rank) + 1
	}
	for i, info := range s.Codex {
		m := metadata[info.Slug]
		m.Efforts, m.DefaultEffort = info.Efforts, info.DefaultEffort
		metadata[info.Slug] = m
		rank[info.Slug] = i + 1
	}
	for _, a := range catalogue.Providers {
		source := s.Conductor[a.Name]
		for _, id := range source.Models {
			slug := id
			if a.Name == "claude" {
				slug = claudeSlug(id)
			}
			m := c.models[slug]
			if m == nil {
				info := metadata[slug]
				m = &model{agent: a, Model: t3.Model{Slug: slug, Name: firstNonEmpty(info.Name, modelName(slug)), IsLegacy: info.Legacy}}
				c.models[slug] = m
				c.order = append(c.order, slug)
			}
			if a.Name == "claude" && strings.HasSuffix(id, "-1m") {
				m.longID = id
			} else {
				m.id = id
			}
		}
	}
	// Use native catalogue order where known, keeping new releases ahead of legacy models.
	slices.SortStableFunc(c.order, func(a, b string) int {
		if c.models[a].IsLegacy != c.models[b].IsLegacy {
			if c.models[a].IsLegacy {
				return 1
			}
			return -1
		}
		if rank[a] == 0 || rank[b] == 0 {
			return rank[b] - rank[a]
		}
		return rank[a] - rank[b]
	})
	for _, slug := range c.order {
		m := c.models[slug]
		m.Capabilities = m.capabilities(s.Conductor[m.agent.Name], metadata[slug])
	}
	def := c.models[s.DefaultClaude]
	if def == nil || def.agent.Name != "claude" {
		def = c.models[claudeSlug(s.Conductor["claude"].Models[0])]
	}
	def.IsDefault = true
	c.defaultSelection = t3.ModelSelection{InstanceID: def.agent.InstanceID, Model: def.Slug}
	return c
}

// New releases can reach Conductor before T3's manifest.
func modelName(slug string) string {
	words := strings.Split(slug, "-")
	for i, word := range words {
		if word == "gpt" {
			words[i] = "GPT"
		} else if word != "" {
			words[i] = strings.ToUpper(word[:1]) + word[1:]
		}
	}
	if words[0] == "Claude" && len(words) == 4 {
		return strings.Join(words[:3], " ") + "." + words[3]
	}
	return strings.Join(words, " ")
}

var effortLabels = map[string]string{
	"none": "None", "low": "Low", "medium": "Medium", "high": "High", "xhigh": "Extra High", "max": "Max", "ultra": "Ultra",
}

func (m *model) capabilities(source catalogue.Agent, info catalogue.Model) t3.ModelCapabilities {
	opts := []t3.OptionDescriptor{}
	effort := t3.OptionDescriptor{ID: "reasoningEffort", Label: "Reasoning", Type: "select", Role: "reasoning"}
	if m.agent.Name == "claude" {
		effort.ID = "effort"
	}
	defaultEffort := info.DefaultEffort
	if defaultEffort == "" && m.agent.Name != "cursor" {
		defaultEffort = "high"
	}
	ultracode := false
	for _, level := range source.Efforts {
		// Without model-specific metadata, only offer unconditional levels.
		if info.Efforts != nil {
			if !slices.Contains(info.Efforts, level) {
				continue
			}
		} else if (m.agent.Name == "codex" && (level == "max" || level == "ultra")) || level == "ultracode" {
			continue
		}
		if level == "ultracode" {
			ultracode = true
		} else if label, ok := effortLabels[level]; ok {
			effort.Options = append(effort.Options, t3.SelectOption{ID: level, Label: label, IsDefault: level == defaultEffort})
		}
	}
	if len(effort.Options) > 0 {
		opts = append(opts, effort)
	}
	if ultracode {
		opts = append(opts, t3.OptionDescriptor{ID: "ultracode", Label: "Ultracode", Type: "boolean"})
	}
	if (m.id == "" || slices.Contains(source.Fast, m.id)) && (m.longID == "" || slices.Contains(source.Fast, m.longID)) {
		if m.agent.Name == "codex" {
			opts = append(opts, t3.OptionDescriptor{ID: "serviceTier", Label: "Service Tier", Type: "select", Options: []t3.SelectOption{
				{ID: "default", Label: "Standard", IsDefault: true}, {ID: "priority", Label: "Fast"},
			}})
		} else {
			opts = append(opts, t3.OptionDescriptor{ID: "fastMode", Label: "Fast Mode", Type: "boolean"})
		}
	}
	if m.id != "" && m.longID != "" {
		opts = append(opts, t3.OptionDescriptor{ID: "contextWindow", Label: "Context Window", Type: "select", Options: []t3.SelectOption{
			{ID: "200k", Label: "200k", IsDefault: info.DefaultContext == "200k"}, {ID: "1m", Label: "1M", IsDefault: info.DefaultContext != "200k"},
		}})
	}
	return t3.ModelCapabilities{OptionDescriptors: opts}
}

func (c *modelCatalogue) providers(checkedAt string, connected bool, problem string) []t3.Provider {
	out := make([]t3.Provider, 0, len(catalogue.Providers))
	for _, a := range catalogue.Providers {
		p := t3.Provider{
			InstanceID:            a.InstanceID,
			Driver:                a.Driver,
			DisplayName:           "Conductor " + a.Label,
			Enabled:               true,
			Installed:             true,
			Status:                "ready",
			Auth:                  t3.ProviderAuth{Status: "authenticated", Label: "Conductor"},
			CheckedAt:             checkedAt,
			SupportedRuntimeModes: []string{"full-access"},
			Models:                []t3.Model{},
		}
		if !connected {
			p.Status = "error"
			p.Auth.Status = "unauthenticated"
			p.Message = problem
		}
		for _, slug := range c.order {
			if m := c.models[slug]; m.agent == a {
				p.Models = append(p.Models, m.Model)
			}
		}
		out = append(out, p)
	}
	return out
}

func providerInstanceSettings() map[string]any {
	out := map[string]any{}
	for _, a := range catalogue.Providers {
		out[a.InstanceID] = map[string]any{"driver": a.Driver, "enabled": true, "displayName": "Conductor " + a.Label}
	}
	return out
}
