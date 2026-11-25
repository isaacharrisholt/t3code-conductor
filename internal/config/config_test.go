package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHideRules(t *testing.T) {
	cases := []struct {
		rule    HideRule
		session Session
		hidden  bool
	}{
		{HideRule{Section: "*"}, Session{Section: "Archie"}, true},
		{HideRule{Section: "*"}, Session{}, false},
		{HideRule{Section: "archie"}, Session{Section: "Archie"}, true},
		{HideRule{Section: "Archie"}, Session{Section: "Reviews"}, false},
		{HideRule{TitlePrefix: "[archie]"}, Session{Title: "[Archie] triage"}, true},
		{HideRule{TitlePrefix: "[archie]"}, Session{Title: "Fix [archie]"}, false},
		{HideRule{WorkspacePrefix: "bot-"}, Session{Workspace: "bot-nightly"}, true},
		// Every field a rule sets must match.
		{HideRule{Section: "*", TitlePrefix: "Nightly"}, Session{Section: "Archie", Title: "Triage"}, false},
		{HideRule{Section: "*", TitlePrefix: "Nightly"}, Session{Section: "Archie", Title: "Nightly run"}, true},
	}
	for _, c := range cases {
		if got := c.rule.Matches(c.session); got != c.hidden {
			t.Errorf("%+v.Matches(%+v) = %v, want %v", c.rule, c.session, got, c.hidden)
		}
	}
}

func TestLoadRefusesMistakes(t *testing.T) {
	t.Setenv("CONDUCTOR_API_KEY", "")
	dir := t.TempDir()
	write := func(body string) string {
		path := filepath.Join(dir, "config.toml")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	for body, want := range map[string]string{
		"api_key = \"k\"\n[[hide]]\n":                        "sets nothing",
		"api_key = \"k\"\n[[hide]]\ntitle_prefx = \"x\"\n":   "unknown setting",
		"listen = \"127.0.0.1:1\"\n":                         "no Conductor API key",
		"api_key = \"k\"\npublic_url = \"acer:8443\"\n":      "public_url",
		"api_key = \"k\"\npublic_url = \"https://a/pair\"\n": "public_url",
	} {
		_, err := Load(write(body))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Load(%q) error = %v, want %q", body, err, want)
		}
	}
}

func TestPublicURLDropsTrailingSlash(t *testing.T) {
	var c Config
	if err := c.SetPublicURL("https://acer.example.ts.net:8443/"); err != nil {
		t.Fatal(err)
	}
	if c.PublicURL != "https://acer.example.ts.net:8443" {
		t.Errorf("PublicURL = %q", c.PublicURL)
	}
}
