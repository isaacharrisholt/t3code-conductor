package gateway

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/isaacharrisholt/t3code-conductor/internal/catalogue"
	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

// Accept selections saved by older clients using Conductor's raw Claude ids.
func (c *modelCatalogue) lookup(id string) *model {
	if m := c.models[id]; m != nil {
		return m
	}
	if m := c.models[claudeSlug(id)]; m != nil && id != "" && (id == m.id || id == m.longID) {
		return m
	}
	return nil
}

// Only Claude models available in both sizes need an explicit context option.
func (m *model) contextWindow(id string) string {
	if m.id == "" || m.longID == "" {
		return ""
	}
	switch id {
	case m.longID:
		return "1m"
	case m.id:
		return "200k"
	}
	return ""
}

// Apply the same defaults T3 displays even when a client sends only the slug.
// Conductor would otherwise choose high effort for both Claude and Codex.
func (c *modelCatalogue) modelChoice(sel t3.ModelSelection) (conductor.ModelChoice, error) {
	if sel.Model == "" {
		sel.Model = c.defaultSelection.Model
	}
	m := c.lookup(sel.Model)
	if m == nil {
		return conductor.ModelChoice{}, fmt.Errorf("Conductor does not list model %q. Choose another model.", sel.Model)
	}
	choice := conductor.ModelChoice{Agent: m.agent.Name, Model: firstNonEmpty(m.id, m.longID)}
	values := map[string]string{}
	for _, opt := range sel.Options {
		var value string
		if json.Unmarshal(opt.Value, &value) != nil {
			value = string(opt.Value)
		}
		values[opt.ID] = value
	}
	if m.agent.Name == "claude" {
		values["effort"] = firstNonEmpty(values["effort"], values["reasoningEffort"])
		if window := m.contextWindow(sel.Model); window != "" {
			values["contextWindow"] = window
		}
	}
	if m.agent.Name == "codex" && values["serviceTier"] == "" && values["fastMode"] == "true" {
		values["serviceTier"] = "priority"
	}
	for _, d := range m.Capabilities.OptionDescriptors {
		value := values[d.ID]
		if d.Type == "select" {
			if value == "" {
				for _, opt := range d.Options {
					if opt.IsDefault {
						value = opt.ID
					}
				}
			}
			if value != "" && !slices.ContainsFunc(d.Options, func(o t3.SelectOption) bool { return o.ID == value }) {
				return conductor.ModelChoice{}, fmt.Errorf("%s does not support %s %q.", m.Name, d.Label, value)
			}
		}
		switch d.ID {
		case "effort", "reasoningEffort":
			choice.Effort = value
		case "ultracode":
			if value == "true" {
				choice.Effort = "ultracode"
			}
		case "contextWindow":
			if value == "1m" {
				choice.Model = m.longID
			}
		case "serviceTier":
			choice.FastMode = t3.Ptr(value == "priority")
		case "fastMode":
			if value != "" {
				choice.FastMode = t3.Ptr(value == "true")
			}
		}
	}
	return choice, nil
}

// A session can outlive its entry in the catalogue. Keep its original model
// visible even after Conductor stops accepting it for new sessions.
func (c *modelCatalogue) sessionModel(id string) *model {
	if id == "" {
		id = c.defaultSelection.Model
	}
	if m := c.lookup(id); m != nil {
		return m
	}
	driver := "claudeAgent"
	switch lower := strings.ToLower(id); {
	case strings.HasPrefix(lower, "gpt"), strings.HasPrefix(lower, "o3"), strings.HasPrefix(lower, "o4"):
		driver = "codex"
	case strings.HasPrefix(lower, "auto"), strings.HasPrefix(lower, "composer"), strings.HasPrefix(lower, "grok"):
		driver = "cursor"
	case strings.HasPrefix(lower, "gemini"):
		driver = "antigravity"
	}
	for _, a := range catalogue.Providers {
		if a.Driver == driver {
			return &model{agent: a, Model: t3.Model{Slug: id}}
		}
	}
	panic("unknown driver")
}

func (m *model) selection(s conductor.Session) t3.ModelSelection {
	sel := t3.ModelSelection{InstanceID: m.agent.Driver, Model: m.Slug}
	add := func(id string, value any) {
		raw, _ := json.Marshal(value)
		sel.Options = append(sel.Options, t3.OptionSelection{ID: id, Value: raw})
	}
	if s.Effort != "" {
		switch {
		case s.Effort == "ultracode":
			add("ultracode", true)
		case m.agent.Name == "claude":
			add("effort", s.Effort)
		default:
			add("reasoningEffort", s.Effort)
		}
	}
	if s.FastMode {
		if m.agent.Name == "codex" {
			add("serviceTier", "priority")
		} else {
			add("fastMode", true)
		}
	}
	if window := m.contextWindow(s.Model); window != "" {
		add("contextWindow", window)
	}
	return sel
}
