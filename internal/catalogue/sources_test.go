package catalogue

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestReadSpecRetainsGoodListsWhenTheDescriptionChanges(t *testing.T) {
	const description = "Accepted model ids by agent — claude: opus-9-1m, sonnet-9; codex: gpt-9.1, gpt-9; cursor: auto; muse: models on your account. Omit model to use the first; antigravity: available to the account, among gemini-9, gemini-9-flash. antigravity needs a model. " +
		"Accepted effort levels by agent — claude: high, max; codex: low, high; cursor: medium; muse: minimal. Omit effort for default — claude: high; codex: high. " +
		"Models accepting fastMode by agent — claude: opus-9-1m; codex: gpt-9.1; cursor: auto. Omit fastMode otherwise."
	spec := func(desc string) []byte {
		text, _ := json.Marshal(desc)
		return []byte(`{"paths":{"/v0/sessions":{"post":{"description":` + string(text) + `}}}}`)
	}
	var s Sources
	if err := s.readSpec(spec(description)); err != nil {
		t.Fatal(err)
	}
	want := Agent{Models: []string{"gpt-9.1", "gpt-9"}, Efforts: []string{"low", "high"}, Fast: []string{"gpt-9.1"}}
	if !reflect.DeepEqual(s.Conductor["codex"], want) || len(s.Conductor["antigravity"].Models) != 2 || len(s.Conductor["muse"].Models) != 0 {
		t.Fatalf("parsed %+v", s.Conductor)
	}
	broken := strings.Replace(description, "gpt-9.1, gpt-9", "gpt-10, any model", 1)
	if err := s.readSpec(spec(broken)); err == nil || !reflect.DeepEqual(s.Conductor["codex"], want) {
		t.Fatalf("bad description replaced working models: %v, %+v", err, s.Conductor)
	}
}
