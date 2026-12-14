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
			`{"favorites":[{"model":"claude-opus-5-5","provider":"conductor-claude"},{"model":"gpt-6-sol","provider":"conductor-codex"}]}`},
		{`{"setModelFavorites":[{"provider":"conductor-claude","model":"opus-5-5-1m","favorite":false}]}`,
			`{"favorites":[{"model":"gpt-6-sol","provider":"conductor-codex"}]}`},
		{`{"setModelsHidden":[{"provider":"conductor-cursor","model":"auto","hidden":true}],"setProviderModelOrder":{"provider":"conductor-codex","modelOrder":["gpt-6-sol","gpt-6-luna"]}}`,
			`{"providerModelPreferences":{"conductor-codex":{"hiddenModels":[],"modelOrder":["gpt-6-sol","gpt-6-luna"]},"conductor-cursor":{"hiddenModels":["auto"],"modelOrder":[]}}}`},
		// Plain preferences merge into what is kept.
		{`{"sidebarProjectGroupingMode":"separate","threadDetailsItems":{"usage":true}}`, `{"sidebarProjectGroupingMode":"separate","threadDetailsItems":{"usage":true}}`},
		{`{"threadDetailsItems":{"files":false}}`, `{"threadDetailsItems":{"files":false,"usage":true}}`},
		// Migration only fills favourites that were never set.
		{`{"migrateModelPreferences":{"favorites":[{"provider":"conductor-claude","model":"fable-5-2"}]}}`,
			`{"favorites":[{"model":"gpt-6-sol","provider":"conductor-codex"}]}`},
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
	if mustJSON(favorites) != `[{"model":"claude-opus-5-5","provider":"conductor-claude"}]` {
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
	if got := mustJSON(settings["favorites"]); got != `[{"model":"claude-opus-4-8","provider":"conductor-claude"}]` {
		t.Fatal(got)
	}
	if got := mustJSON(settings["providerModelPreferences"]); got != `{"conductor-claude":{"hiddenModels":["claude-sonnet-4-6"],"modelOrder":["claude-opus-4-8","claude-fable-5-2"]}}` {
		t.Fatal(got)
	}
}
