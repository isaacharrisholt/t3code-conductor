// Package config reads the gateway's TOML config.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/BurntSushi/toml"
)

type Config struct {
	// Conductor API key. CONDUCTOR_API_KEY overrides it.
	APIKey string `toml:"api_key"`
	// Conductor's API origin; only tests and the fake change it. CONDUCTOR_API_URL overrides it.
	APIURL string `toml:"api_url"`
	// Address the gateway listens on. Loopback by default; a tailnet address lets phones pair.
	Listen string `toml:"listen"`
	// Where clients reach the gateway when a proxy sits in front of it, such as
	// https://host.tailnet.ts.net:8443 behind Tailscale Funnel. Pairing links use it.
	PublicURL string `toml:"public_url"`
	// The environment's name in T3 Code.
	Label string `toml:"label"`
	// Sessions matching any rule never reach T3 Code.
	Hide []HideRule `toml:"hide"`
}

// HideRule matches a session when every field it sets matches. Matching ignores case.
type HideRule struct {
	// One of your Conductor sections by name, or "*" for any of them. Pinned is not a section
	// here; Pinned below matches it.
	Section string `toml:"section"`
	// Pinned workspaces.
	Pinned bool `toml:"pinned"`
	// The start of the session's title.
	TitlePrefix string `toml:"title_prefix"`
	// The start of the workspace's name.
	WorkspacePrefix string `toml:"workspace_prefix"`
}

// Session is what a hide rule can see of a session.
type Session struct {
	Title     string
	Workspace string
	// The custom section the workspace is in; empty when it is in none, or pinned.
	Section string
	Pinned  bool
}

func (r HideRule) Matches(s Session) bool {
	if r.Section != "" {
		if s.Section == "" || (r.Section != "*" && !strings.EqualFold(r.Section, s.Section)) {
			return false
		}
	}
	if r.Pinned && !s.Pinned {
		return false
	}
	if r.TitlePrefix != "" && !hasPrefixFold(s.Title, r.TitlePrefix) {
		return false
	}
	if r.WorkspacePrefix != "" && !hasPrefixFold(s.Workspace, r.WorkspacePrefix) {
		return false
	}
	return true
}

func (c Config) Hidden(s Session) bool {
	for _, rule := range c.Hide {
		if rule.Matches(s) {
			return true
		}
	}
	return false
}

// HiddenWorkspace reports whether a rule hides every session in a workspace, whatever its
// title, so the gateway need not read the workspace's sessions at all. The session's title is
// ignored.
func (c Config) HiddenWorkspace(s Session) bool {
	for _, rule := range c.Hide {
		if rule.TitlePrefix == "" && rule.Matches(s) {
			return true
		}
	}
	return false
}

func hasPrefixFold(s, prefix string) bool {
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

// Dir is where the config and state live: $XDG_CONFIG_HOME/t3code-conductor, else
// ~/.config/t3code-conductor on every platform.
func Dir() (string, error) {
	if dir := os.Getenv("XDG_CONFIG_HOME"); dir != "" {
		return filepath.Join(dir, "t3code-conductor"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".config", "t3code-conductor"), nil
}

// Load reads the config at path. A missing file is an empty config, so the API key can come
// from the environment alone.
func Load(path string) (Config, error) {
	var c Config
	meta, err := toml.DecodeFile(path, &c)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return Config{}, fmt.Errorf("reading %s: %w", path, err)
	}
	if err == nil {
		if undecoded := meta.Undecoded(); len(undecoded) > 0 {
			return Config{}, fmt.Errorf("%s: unknown setting %q", path, undecoded[0].String())
		}
	}
	for i, rule := range c.Hide {
		if rule == (HideRule{}) {
			return Config{}, fmt.Errorf("%s: hide rule %d sets nothing, so it would hide every session", path, i+1)
		}
	}
	if err := c.SetPublicURL(c.PublicURL); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	if key := os.Getenv("CONDUCTOR_API_KEY"); key != "" {
		c.APIKey = key
	}
	if u := os.Getenv("CONDUCTOR_API_URL"); u != "" {
		c.APIURL = u
	}
	if c.Listen == "" {
		c.Listen = "127.0.0.1:3780"
	}
	if c.Label == "" {
		c.Label = "Conductor"
	}
	if c.APIKey == "" {
		return Config{}, fmt.Errorf("no Conductor API key: set api_key in %s or CONDUCTOR_API_KEY", path)
	}
	return c, nil
}

// SetPublicURL checks and sets the public URL. Pairing links are this URL plus a path, so it
// must be a bare origin: a scheme and host, with no path.
func (c *Config) SetPublicURL(raw string) error {
	if raw == "" {
		c.PublicURL = ""
		return nil
	}
	u, err := url.Parse(strings.TrimSuffix(raw, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("public_url %q must look like https://host:port, with no path", raw)
	}
	c.PublicURL = u.String()
	return nil
}
