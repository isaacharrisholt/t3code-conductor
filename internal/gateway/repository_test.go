package gateway

import "testing"

// Keys must equal T3's own, or a Conductor project will not group with its local checkout.
func TestRepositoryKeyMatchesT3(t *testing.T) {
	for remote, want := range map[string]string{
		"https://github.com/Owner/Repo.git":      "github.com/owner/repo",
		"https://github.com/owner/repo/":         "github.com/owner/repo",
		"git@github.com:owner/repo.git":          "github.com/owner/repo",
		"ssh://git@github.com:22/owner/repo.git": "github.com/owner/repo",
		"https://gitlab.com/group/sub/project":   "gitlab.com/group/sub/project",
		"https://github.com/owner/a%20(b)":       "github.com/owner/a%20(b)",
		"https://github.com/owner/a b":           "github.com/owner/a%20b",
		"C:/code/repo":                           "",
		"/home/me/repo":                          "",
	} {
		if got := repositoryKey(remote); got != want {
			t.Errorf("repositoryKey(%q) = %q, want %q", remote, got, want)
		}
	}
}

func TestSSHRemote(t *testing.T) {
	cases := map[string]string{
		"https://github.com/acme/gadgets":           "git@github.com:acme/gadgets",
		"https://github.com/acme/widgets.git":       "git@github.com:acme/widgets.git",
		"https://gitlab.example.com/group/sub/repo": "git@gitlab.example.com:group/sub/repo",
		"git@github.com:acme/widgets.git":           "",
		"https://git.example.com:8443/acme/widgets": "",
		"https://github.com/":                       "",
	}
	for remote, want := range cases {
		got, ok := sshRemote(remote)
		if got != want || ok != (want != "") {
			t.Errorf("sshRemote(%q) = %q, %v; want %q", remote, got, ok, want)
		}
	}
}
