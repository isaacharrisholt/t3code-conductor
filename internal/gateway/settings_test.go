package gateway

import (
	"encoding/json"
	"testing"
)

func TestSettingsPatches(t *testing.T) {
	steps := []struct {
		patch string
		want  string // the keys this test checks, as JSON
	}{
		{`{"setModelFavorites":[{"provider":"conductor-claude","model":"opus-5-5-1m","favorite":true},{"provider":"conductor-codex","model":"gpt-6-sol","favorite":true}]}`,
			`{"favorites":[{"model":"claude-opus-5-5","provider":"claudeAgent"},{"model":"gpt-6-sol","provider":"codex"}]}`},
		{`{"setModelFavorites":[{"provider":"conductor-claude","model":"opus-5-5-1m","favorite":false}]}`,
			`{"favorites":[{"model":"gpt-6-sol","provider":"codex"}]}`},
		{`{"setModelsHidden":[{"provider":"conductor-cursor","model":"auto","hidden":true}],"setProviderModelOrder":{"provider":"conductor-codex","modelOrder":["gpt-6-sol","gpt-6-luna"]}}`,
			`{"providerModelPreferences":{"codex":{"hiddenModels":[],"modelOrder":["gpt-6-sol","gpt-6-luna"]},"cursor":{"hiddenModels":["auto"],"modelOrder":[]}}}`},
		// Plain preferences merge into what is kept.
		{`{"sidebarProjectGroupingMode":"separate","threadDetailsItems":{"usage":true}}`, `{"sidebarProjectGroupingMode":"separate","threadDetailsItems":{"usage":true}}`},
		{`{"threadDetailsItems":{"files":false}}`, `{"threadDetailsItems":{"files":false,"usage":true}}`},
		// Migration only fills favourites that were never set.
		{`{"migrateModelPreferences":{"favorites":[{"provider":"claudeAgent","model":"fable-5-2"}]}}`,
			`{"favorites":[{"model":"gpt-6-sol","provider":"codex"}]}`},
	}
	settings := map[string]any{}
	for _, step := range steps {
		var patch, want map[string]any
		if err := json.Unmarshal([]byte(step.patch), &patch); err != nil {
			t.Fatal(err)
		}
		_ = json.Unmarshal([]byte(step.want), &want)
		next, err := applySettingsPatch(settings, patch)
		if err != nil {
			t.Fatalf("%s: %v", step.patch, err)
		}
		for key, value := range want {
			if mustJSON(next[key]) != mustJSON(value) {
				t.Errorf("after %s\n%s = %s, want %s", step.patch, key, mustJSON(next[key]), mustJSON(value))
			}
		}
		settings = next
	}
	if _, err := applySettingsPatch(settings, map[string]any{"worktreesDirectory": "/tmp", "favorites": []any{}}); err == nil {
		t.Error("a patch with a setting the gateway cannot use was accepted")
	}
}

// Through the RPC: favourites stick, reach the config stream, and match T3's contracts.
func TestSettingsOverRPC(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	config := c.subscribe("subscribeServerConfig", map[string]any{})
	config.next()

	exit := c.call("server.updateSettings", map[string]any{"patch": map[string]any{
		"setModelFavorites": []any{map[string]any{"provider": "conductor-claude", "model": "opus-5-5-1m", "favorite": true}},
	}})
	if exit["_tag"] != "Success" {
		t.Fatalf("update = %s", mustJSON(exit))
	}
	update := config.until(func(v map[string]any) bool { return v["type"] == "settingsUpdated" })
	favorites := update["payload"].(map[string]any)["settings"].(map[string]any)["favorites"]
	if mustJSON(favorites) != `[{"model":"claude-opus-5-5","provider":"claudeAgent"}]` {
		t.Fatalf("favourites = %s", mustJSON(favorites))
	}
	if got := c.call("server.getSettings", map[string]any{})["value"].(map[string]any)["favorites"]; mustJSON(got) != mustJSON(favorites) {
		t.Fatalf("getSettings favourites = %s", mustJSON(got))
	}

	exit = c.call("server.updateSettings", map[string]any{"patch": map[string]any{"worktreesDirectory": "/tmp/elsewhere"}})
	cause, _ := exit["cause"].([]any)
	if exit["_tag"] != "Failure" || len(cause) == 0 || cause[0].(map[string]any)["_tag"] != "Fail" {
		t.Fatalf("an unsupported setting was not refused: %s", mustJSON(exit))
	}
}

func TestSharedDefaultReplacesOptionsAndIsInheritedByProjects(t *testing.T) {
	c := newEnv(t).connect()
	save := func(selection map[string]any) {
		t.Helper()
		exit := c.call("server.updateSettings", map[string]any{"patch": map[string]any{"defaultModelSelection": selection}})
		if exit["_tag"] != "Success" {
			t.Fatal(mustJSON(exit))
		}
		got := c.call("server.getConfig", map[string]any{})["value"].(map[string]any)["settings"].(map[string]any)["defaultModelSelection"]
		if mustJSON(got) != mustJSON(selection) {
			t.Errorf("shared default = %s, want %s", mustJSON(got), mustJSON(selection))
		}
	}
	// Re-picking even the same model from Mixed sends a complete selection
	// without options. Any leftover options keep the shared picker mixed.
	save(map[string]any{"instanceId": "codex", "model": "gpt-6.3-astra", "options": []any{
		map[string]any{"id": "reasoningEffort", "value": "high"},
		map[string]any{"id": "serviceTier", "value": "default"},
	}})
	save(map[string]any{"instanceId": "codex", "model": "gpt-6.3-astra"})
	// A shared effort edit may also carry options only a native provider uses.
	save(map[string]any{"instanceId": "codex", "model": "gpt-6.3-astra", "options": []any{
		map[string]any{"id": "reasoningEffort", "value": "high"},
		map[string]any{"id": "cyberAccessProgram", "value": "standard"},
	}})
	snapshot := c.subscribe("orchestration.subscribeShell", map[string]any{}).next()["snapshot"].(map[string]any)
	for _, row := range snapshot["projects"].([]any) {
		if override := row.(map[string]any)["defaultModelSelection"]; override != nil {
			t.Errorf("project overrides the shared choice with %s", mustJSON(override))
		}
	}
}

func TestReopenWithOldModelIDs(t *testing.T) {
	store := newEnv(t).hub.store
	_, err := store.UpdateSettings(func(_ map[string]any) (map[string]any, error) {
		return map[string]any{
			"favorites":                []modelRef{{"conductor-claude", "opus-4-8-1m"}, {"conductor-claude", "opus-4-8"}},
			"providerModelPreferences": map[string]modelPreference{"conductor-claude": {HiddenModels: []string{"sonnet-4-6-1m"}, ModelOrder: []string{"opus-4-8", "fable-5-2", "opus-4-8-1m"}}},
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(store.path)
	if err != nil {
		t.Fatal(err)
	}
	settings := reopened.Settings()
	if got := mustJSON(settings["favorites"]); got != `[{"model":"claude-opus-4-8","provider":"claudeAgent"}]` {
		t.Fatal(got)
	}
	if got := mustJSON(settings["providerModelPreferences"]); got != `{"claudeAgent":{"hiddenModels":["claude-sonnet-4-6"],"modelOrder":["claude-opus-4-8","claude-fable-5-2"]}}` {
		t.Fatal(got)
	}
}

func TestSharedPickerAfterProviderMigration(t *testing.T) {
	e := newEnv(t)
	// T3 copies preferences from the local environment before the user
	// configures the gateway. Both versions can therefore be present.
	var old map[string]any
	if err := json.Unmarshal([]byte(`{
		"defaultModelSelection":{"instanceId":"conductor-codex","model":"gpt-6.3-astra","options":[{"id":"reasoningEffort","value":"high"}]},
		"favorites":[{"provider":"codex","model":"gpt-6.3-astra"},{"provider":"conductor-codex","model":"gpt-6.3-astra"}],
		"providerModelPreferences":{
			"codex":{"hiddenModels":["a"],"modelOrder":["a","b"]},
			"conductor-codex":{"hiddenModels":["b"],"modelOrder":["b","c"]}
		},
		"projectSettingsOverrides":{"p":{
			"defaultModelSelection":{"instanceId":"conductor-claude","model":"sonnet-4-6-1m"},
			"providerInstances":{"conductor-cursor":{"enabled":false}}
		}}
	}`), &old); err != nil {
		t.Fatal(err)
	}
	migrated, err := applySettingsPatch(old, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := mustJSON(migrated["favorites"]); got != `[{"model":"gpt-6.3-astra","provider":"codex"}]` {
		t.Fatal(got)
	}
	if got := mustJSON(migrated["providerModelPreferences"]); got != `{"codex":{"hiddenModels":["b","a"],"modelOrder":["b","c","a"]}}` {
		t.Fatal(got)
	}
	if got := mustJSON(migrated["projectSettingsOverrides"]); got != `{"p":{"defaultModelSelection":{"instanceId":"claudeAgent","model":"claude-sonnet-4-6","options":[{"id":"contextWindow","value":"1m"}]},"providerInstances":{"cursor":{"enabled":false}}}}` {
		t.Fatal(got)
	}
	if _, err := e.hub.store.UpdateSettings(func(_ map[string]any) (map[string]any, error) { return migrated, nil }); err != nil {
		t.Fatal(err)
	}
	client := e.connect()
	cfg := client.call("server.getConfig", map[string]any{})["value"].(map[string]any)
	settings := cfg["settings"].(map[string]any)
	selection := settings["defaultModelSelection"].(map[string]any)
	if got := mustJSON(selection); got != `{"instanceId":"codex","model":"gpt-6.3-astra","options":[{"id":"reasoningEffort","value":"high"}]}` {
		t.Fatal(got)
	}
	// The shared picker looks up the local instance id on every environment,
	// then checks its driver and model slug.
	instances := settings["providerInstances"].(map[string]any)
	for _, value := range cfg["providers"].([]any) {
		p := value.(map[string]any)
		if p["instanceId"] != "codex" || p["driver"] != "codex" || p["enabled"] != true || instances["codex"].(map[string]any)["enabled"] != true {
			continue
		}
		for _, model := range p["models"].([]any) {
			if model.(map[string]any)["slug"] == selection["model"] {
				return
			}
		}
	}
	t.Fatal("shared Codex selection unavailable")
}
