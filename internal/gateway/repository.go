package gateway

import (
	"net/url"
	"regexp"
	"strings"
)

var scpRemote = regexp.MustCompile(`^(?:[a-z0-9._-]+@)?([^@:/\\\s\[\]]+):/?([^/\s]+(?:/[^/\s]+)+)$`)

// repositoryKey is the `host/owner/repo` key T3 derives from a git remote
// (normalizeGitRemoteUrl in T3's packages/shared/src/git.ts), or "" for a remote with no host.
// Clients group projects whose keys match, so this must spell keys exactly as T3 does.
func repositoryKey(remote string) string {
	normalized := strings.ToLower(strings.TrimRight(strings.TrimSpace(remote), "/"))
	normalized = strings.TrimSuffix(normalized, ".git")
	for _, scheme := range []string{"ssh://", "https://", "http://", "git://"} {
		if !strings.HasPrefix(normalized, scheme) {
			continue
		}
		u, err := url.Parse(normalized)
		if err != nil || u.Hostname() == "" {
			return ""
		}
		var segments []string
		for _, s := range strings.Split(strings.TrimSuffix(strings.TrimRight(u.Path, "/"), ".git"), "/") {
			if s != "" {
				segments = append(segments, s)
			}
		}
		if len(segments) < 2 {
			return ""
		}
		return u.Hostname() + "/" + canonicalPath(strings.Join(segments, "/"))
	}
	// A one-letter prefix is a Windows drive, not an SCP host.
	if len(normalized) > 1 && normalized[1] == ':' {
		return ""
	}
	if m := scpRemote.FindStringSubmatch(normalized); m != nil {
		return m[1] + "/" + canonicalPath(m[2])
	}
	return ""
}

// canonicalPath spells each path segment one way, as T3's canonicalRepositoryPath does.
func canonicalPath(path string) string {
	segments := strings.Split(path, "/")
	for i, s := range segments {
		if decoded, err := url.PathUnescape(s); err == nil {
			s = decoded
		}
		segments[i] = strings.ToLower(encodeURIComponent(strings.ToLower(s)))
	}
	return strings.Join(segments, "/")
}

// encodeURIComponent matches JavaScript's: everything but A-Z a-z 0-9 - _ . ! ~ * ' ( ) is escaped.
func encodeURIComponent(s string) string {
	var b strings.Builder
	for _, c := range []byte(s) {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("-_.!~*'()", c) >= 0 {
			b.WriteByte(c)
		} else {
			b.WriteString("%" + strings.ToUpper(string("0123456789abcdef"[c>>4])+string("0123456789abcdef"[c&15])))
		}
	}
	return b.String()
}
