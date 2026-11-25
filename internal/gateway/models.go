package gateway

import (
	"encoding/json"
	"strings"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

// Each Conductor agent is its own T3 provider instance on the matching built-in driver, so
// stock clients draw the right icon.
type agent struct {
	Name       string // Conductor's agent id
	InstanceID string
	Driver     string
	Label      string
	Efforts    []string
	// Empty when Conductor picks.
	DefaultEffort string
}

var agents = []agent{
	{Name: "claude", InstanceID: "conductor-claude", Driver: "claudeAgent", Label: "Claude", Efforts: []string{"low", "medium", "high", "xhigh", "max"}, DefaultEffort: "high"},
	{Name: "codex", InstanceID: "conductor-codex", Driver: "codex", Label: "Codex", Efforts: []string{"none", "low", "medium", "high", "xhigh"}, DefaultEffort: "high"},
	{Name: "cursor", InstanceID: "conductor-cursor", Driver: "cursor", Label: "Cursor", Efforts: []string{"low", "medium", "high", "xhigh"}},
}

// The agent/model pairs `POST /v0/sessions` accepts, from Conductor's OpenAPI description.
// Model ids are unique across agents.
var models = []struct {
	Agent, Model, Name string
	FastMode           bool
}{
	{"claude", "opus-5-5-1m", "Claude Opus 5.5 (1M)", true},
	{"claude", "fable-5-2", "Claude Fable 5.2", true},
	{"claude", "fable-5-1", "Claude Fable 5.1", false},
	{"claude", "fable-5", "Claude Fable 5", false},
	{"claude", "opus-5-1m", "Claude Opus 5 (1M)", true},
	{"claude", "opus-4-8-1m", "Claude Opus 4.8 (1M)", true},
	{"claude", "opus-4-8", "Claude Opus 4.8", true},
	{"claude", "opus-4-7-1m", "Claude Opus 4.7 (1M)", true},
	{"claude", "opus-4-7", "Claude Opus 4.7", true},
	{"claude", "opus-4-6-1m", "Claude Opus 4.6 (1M)", true},
	{"claude", "sonnet-5-5-1m", "Claude Sonnet 5.5 (1M)", false},
	{"claude", "sonnet-5-1m", "Claude Sonnet 5 (1M)", false},
	{"claude", "sonnet-4-6-1m", "Claude Sonnet 4.6 (1M)", false},
	{"claude", "sonnet-4-6", "Claude Sonnet 4.6", false},
	{"claude", "haiku-5-5-1m", "Claude Haiku 5.5 (1M)", false},
	{"claude", "haiku-4-5", "Claude Haiku 4.5", false},
	{"codex", "gpt-6.2-astra", "GPT-6.2 Astra", true},
	{"codex", "gpt-6.2-sol", "GPT-6.2 Sol", true},
	{"codex", "gpt-6-astra", "GPT-6 Astra", true},
	{"codex", "gpt-6.1-sol", "GPT-6.1 Sol", true},
	{"codex", "gpt-6.1-terra", "GPT-6.1 Terra", true},
	{"codex", "gpt-6-sol", "GPT-6 Sol", true},
	{"codex", "gpt-6-luna", "GPT-6 Luna", true},
	{"codex", "gpt-5.6-sol", "GPT-5.6 Sol", true},
	{"codex", "gpt-5.6-terra", "GPT-5.6 Terra", true},
	{"codex", "gpt-5.6-luna", "GPT-5.6 Luna", true},
	{"codex", "gpt-5.5", "GPT-5.5", true},
	{"codex", "gpt-5.4", "GPT-5.4", true},
	{"codex", "gpt-5.3-codex", "GPT-5.3 Codex", true},
	{"codex", "gpt-5.3-codex-spark", "GPT-5.3 Codex Spark", true},
	{"codex", "gpt-5.2-codex", "GPT-5.2 Codex", true},
	{"codex", "gpt-daybreak-blue-latest", "GPT Daybreak Blue", true},
	{"cursor", "auto", "Cursor Auto", true},
	{"cursor", "composer-2.5", "Cursor Composer 2.5", true},
	{"cursor", "grok-4.7", "Cursor Grok 4.7", true},
	{"cursor", "grok-4.6", "Cursor Grok 4.6", true},
	{"cursor", "grok-4.5", "Cursor Grok 4.5", true},
}

const (
	effortOption   = "reasoningEffort"
	fastModeOption = "fastMode"
	defaultModel   = "opus-5-5-1m"
)

var effortLabels = map[string]string{
	"none": "None", "low": "Low", "medium": "Medium", "high": "High", "xhigh": "Extra High", "max": "Max",
}

func agentNamed(name string) agent {
	for _, a := range agents {
		if a.Name == name {
			return a
		}
	}
	return agents[0]
}

func agentForInstance(instanceID string) (agent, bool) {
	for _, a := range agents {
		if a.InstanceID == instanceID {
			return a, true
		}
	}
	return agent{}, false
}

// agentForModel names the agent that runs a model, guessing from the name for models newer
// than the catalogue.
func agentForModel(model string) agent {
	for _, m := range models {
		if m.Model == model {
			return agentNamed(m.Agent)
		}
	}
	switch lower := strings.ToLower(model); {
	case strings.HasPrefix(lower, "gpt"), strings.HasPrefix(lower, "o3"), strings.HasPrefix(lower, "o4"):
		return agentNamed("codex")
	case strings.HasPrefix(lower, "auto"), strings.HasPrefix(lower, "composer"), strings.HasPrefix(lower, "grok"):
		return agentNamed("cursor")
	}
	return agentNamed("claude")
}

func modelCapabilities(a agent, fastMode bool) t3.ModelCapabilities {
	effort := t3.OptionDescriptor{ID: effortOption, Label: "Reasoning", Type: "select", Role: "reasoning"}
	for _, level := range a.Efforts {
		effort.Options = append(effort.Options, t3.SelectOption{ID: level, Label: effortLabels[level], IsDefault: level == a.DefaultEffort})
	}
	descriptors := []t3.OptionDescriptor{effort}
	if fastMode {
		descriptors = append(descriptors, t3.OptionDescriptor{ID: fastModeOption, Label: "Fast mode", Type: "boolean"})
	}
	return t3.ModelCapabilities{OptionDescriptors: descriptors}
}

func providers(checkedAt string, connected bool, problem string) []t3.Provider {
	out := make([]t3.Provider, 0, len(agents))
	for _, a := range agents {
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
		for _, m := range models {
			if m.Agent != a.Name {
				continue
			}
			p.Models = append(p.Models, t3.Model{
				Slug:         m.Model,
				Name:         m.Name,
				IsDefault:    m.Model == defaultModel,
				Capabilities: modelCapabilities(a, m.FastMode),
			})
		}
		out = append(out, p)
	}
	return out
}

// modelChoice is the Conductor agent, model, effort and fast mode a T3 selection asks for.
func modelChoice(sel t3.ModelSelection) conductor.ModelChoice {
	a := agentForModel(sel.Model)
	if byInstance, ok := agentForInstance(sel.InstanceID); ok && sel.Model == "" {
		a = byInstance
	}
	choice := conductor.ModelChoice{Agent: a.Name, Model: sel.Model}
	for _, opt := range sel.Options {
		switch opt.ID {
		case effortOption:
			var effort string
			if json.Unmarshal(opt.Value, &effort) == nil {
				for _, level := range a.Efforts {
					if level == effort {
						choice.Effort = effort
					}
				}
			}
		case fastModeOption:
			var fast bool
			if json.Unmarshal(opt.Value, &fast) == nil {
				choice.FastMode = &fast
			}
		}
	}
	return choice
}

// selectionOf is the T3 selection a Conductor session runs on.
func selectionOf(s conductor.Session) t3.ModelSelection {
	model := s.Model
	if model == "" {
		model = defaultModel
	}
	a := agentForModel(model)
	sel := t3.ModelSelection{InstanceID: a.InstanceID, Model: model}
	if s.Effort != "" {
		sel.Options = append(sel.Options, t3.OptionSelection{ID: effortOption, Value: jsonString(s.Effort)})
	}
	if s.FastMode {
		sel.Options = append(sel.Options, t3.OptionSelection{ID: fastModeOption, Value: json.RawMessage("true")})
	}
	return sel
}

func jsonString(s string) json.RawMessage {
	b, _ := json.Marshal(s)
	return b
}

// providerInstanceSettings enables each agent's instance in the settings clients read. A
// client treats an instance that is not its driver's default as off unless settings say so.
func providerInstanceSettings() map[string]any {
	out := map[string]any{}
	for _, a := range agents {
		out[a.InstanceID] = map[string]any{"driver": a.Driver, "enabled": true, "displayName": "Conductor " + a.Label}
	}
	return out
}
