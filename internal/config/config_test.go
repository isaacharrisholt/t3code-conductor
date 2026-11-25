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
		// "*" leaves pins alone; naming the section still hides them.
		// Pins are not a section: only pinned = true matches them.
		{HideRule{Section: "*"}, Session{Pinned: true}, false},
		{HideRule{Section: "Pinned"}, Session{Pinned: true}, false},
		{HideRule{Pinned: true}, Session{Pinned: true}, true},
		{HideRule{Pinned: true}, Session{Section: "Archie"}, false},
		{HideRule{Pinned: true, TitlePrefix: "WIP"}, Session{Pinned: true, Title: "Release"}, false},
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

func TestHiddenWorkspace(t *testing.T) {
	c := Config{Hide: []HideRule{{Section: "Archie"}, {Section: "*", TitlePrefix: "Nightly"}, {WorkspacePrefix: "bot-"}}}
	cases := []struct {
		workspace, section string
		hidden             bool
	}{
		{"fix-login", "archie", true},
		{"bot-sweep", "", true},
		// A title rule hides some of a workspace's sessions, never the whole workspace.
		{"fix-login", "Reviews", false},
		{"fix-login", "", false},
	}
	for _, x := range cases {
		if got := c.HiddenWorkspace(Session{Workspace: x.workspace, Section: x.section}); got != x.hidden {
			t.Errorf("HiddenWorkspace(%q, %q) = %v, want %v", x.workspace, x.section, got, x.hidden)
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
