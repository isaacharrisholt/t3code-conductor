package gateway

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	"github.com/isaacharrisholt/t3code-conductor/internal/catalogue"
	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

func TestCatalogueRefreshAndLaunch(t *testing.T) {
	e := newEnv(t)
	client := e.connect()
	config := client.subscribe("subscribeServerConfig", map[string]any{})
	config.next()

	// A release appears in Conductor before T3 has a profile for it.
	s := bundledSources()
	claude := s.Conductor["claude"]
	claude.Models = append(claude.Models, "opus-9-2-1m", "opus-9-2")
	claude.Fast = append(claude.Fast, "opus-9-2-1m", "opus-9-2")
	s.Conductor["claude"] = claude
	s.DefaultClaude = "claude-opus-9-2"
	e.hub.setCatalogue(buildCatalogue(s))
	snapshot := config.until(func(v map[string]any) bool { return v["type"] == "snapshot" })
	var cfg t3.ServerConfig
	if err := reshape(snapshot["config"], &cfg); err != nil {
		t.Fatal(err)
	}
	var matches []t3.Model
	for _, p := range cfg.Providers {
		for _, m := range p.Models {
			if m.Slug == s.DefaultClaude {
				matches = append(matches, m)
			}
		}
	}
	if len(matches) != 1 || !matches[0].IsDefault || matches[0].Name != "Claude Opus 9.2" {
		t.Fatalf("updated picker = %+v", matches)
	}
	sel := map[string]any{"instanceId": "conductor-claude", "model": s.DefaultClaude, "options": []any{
		map[string]any{"id": "effort", "value": "max"}, map[string]any{"id": "fastMode", "value": true}, map[string]any{"id": "contextWindow", "value": "1m"},
	}}
	exit := client.call("orchestration.launchThread", map[string]any{
		"commandId": "launch", "threadId": "new-model", "projectId": "proj-1", "title": "Test a new model",
		"modelSelection": sel, "runtimeMode": "full-access", "interactionMode": "default",
		"workspaceStrategy": map[string]any{"type": "existing_worktree", "worktreePath": workspacePath("ws-1")},
		"initialMessage":    map[string]any{"messageId": "first", "text": "Hello", "attachments": []any{}},
	})
	if exit["_tag"] != "Success" {
		t.Fatal(mustJSON(exit))
	}
	sessions, err := e.hub.api.ListWorkspaceSessions(context.Background(), "ws-1")
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(sessions, func(s conductor.Session) bool { return s.ID == "new-model" })
	if i < 0 || sessions[i].Model != "opus-9-2-1m" || sessions[i].Effort != "max" || !sessions[i].FastMode {
		t.Fatalf("Conductor received %+v", sessions)
	}
	e.poll()
	projection := client.call("orchestration.getThreadProjection", map[string]any{"threadId": "new-model"})["value"].(map[string]any)
	got := projection["thread"].(map[string]any)["modelSelection"]
	if mustJSON(got) != mustJSON(sel) {
		t.Fatalf("selection after sync = %s", mustJSON(got))
	}
}

// Every Conductor id, including both sizes of a Claude model, must survive
// opening a session and using its selection for a new thread.
func TestSessionModelRoundTrip(t *testing.T) {
	sources := bundledSources()
	c := buildCatalogue(sources)
	total := 0
	for agent, source := range sources.Conductor {
		for _, id := range source.Models {
			total++
			sel := c.sessionModel(id).selection(conductor.Session{Model: id})
			choice, err := c.modelChoice(sel)
			if err != nil || choice.Agent != agent || choice.Model != id {
				t.Errorf("%s/%s via %s became %+v, %v", agent, id, mustJSON(sel), choice, err)
			}
		}
	}
	t.Logf("%d Conductor ids across %d picker entries", total, len(c.models))
}

func TestModelOptionsRoundTrip(t *testing.T) {
	s := bundledSources()
	s.Codex = []catalogue.Model{{Slug: "gpt-9", Efforts: []string{"low", "high", "max", "persistent"}, DefaultEffort: "low"}}
	s.Conductor["codex"] = catalogue.Agent{Models: []string{"gpt-9"}, Efforts: []string{"low", "high", "max", "ultra"}, Fast: []string{"gpt-9"}}
	c := buildCatalogue(s)
	for _, tc := range []struct {
		model, options, agent, id, effort string
		fast                              bool
	}{
		{"gpt-9", `[]`, "codex", "gpt-9", "low", false},
		{"gpt-9", `[{"id":"reasoningEffort","value":"max"},{"id":"serviceTier","value":"priority"}]`, "codex", "gpt-9", "max", true},
		{"gpt-9", `[{"id":"fastMode","value":true}]`, "codex", "gpt-9", "low", true},
		{"claude-opus-5-5", `[{"id":"ultracode","value":true}]`, "claude", "opus-5-5-1m", "ultracode", false},
		{"sonnet-4-6-1m", `[{"id":"reasoningEffort","value":"high"}]`, "claude", "sonnet-4-6-1m", "high", false},
		{"claude-sonnet-4-6", `[{"id":"contextWindow","value":"200k"}]`, "claude", "sonnet-4-6", "high", false},
		{"gemini-4-neon", `[]`, "antigravity", "gemini-4-neon", "", false},
	} {
		sel := t3.ModelSelection{Model: tc.model}
		if err := json.Unmarshal([]byte(tc.options), &sel.Options); err != nil {
			t.Fatal(err)
		}
		choice, err := c.modelChoice(sel)
		if err != nil || choice.Model != tc.id || choice.Agent != tc.agent || choice.Effort != tc.effort || (choice.FastMode != nil && *choice.FastMode) != tc.fast {
			t.Fatalf("%s %s: %+v, %v", tc.model, tc.options, choice, err)
		}
		back := c.sessionModel(choice.Model).selection(conductor.Session{Model: choice.Model, Effort: choice.Effort, FastMode: tc.fast})
		again, err := c.modelChoice(back)
		if err != nil || !reflect.DeepEqual(again, choice) {
			t.Fatalf("round trip %s became %+v via %s: %v", tc.model, again, mustJSON(back), err)
		}
	}
	for _, bad := range []string{`"persistent"`, `"ultra"`} {
		if _, err := c.modelChoice(t3.ModelSelection{Model: "gpt-9", Options: []t3.OptionSelection{{ID: "reasoningEffort", Value: json.RawMessage(bad)}}}); err == nil {
			t.Errorf("accepted effort %s outside shared levels", bad)
		}
	}
}
