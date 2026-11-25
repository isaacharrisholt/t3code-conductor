package gateway

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"os/exec"
	"sort"
	"strings"
	"time"
)

// Conductor does not list a repository's branches, so the base-branch picker reads them from
// the project's remote with the git and credentials of the machine the gateway runs on.
const refsCacheTTL = 5 * time.Minute

type remoteRefs struct {
	branches []string
	// Empty when the remote did not say.
	defaultBranch string
	readAt        time.Time
}

// lsRemote lists a remote's branches and its default branch.
func lsRemote(ctx context.Context, remote string) ([]string, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", "ls-remote", "--symref", remote, "HEAD", "refs/heads/*")
	// Never wait on a credential prompt nobody can see.
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_SSH_COMMAND=ssh -o BatchMode=yes")
	out, err := cmd.Output()
	if err != nil {
		return nil, "", err
	}
	var branches []string
	defaultBranch := ""
	for _, line := range strings.Split(string(out), "\n") {
		if target, ok := strings.CutPrefix(line, "ref: refs/heads/"); ok {
			defaultBranch, _, _ = strings.Cut(target, "\t")
			continue
		}
		if _, ref, ok := strings.Cut(line, "\t"); ok {
			if name, ok := strings.CutPrefix(ref, "refs/heads/"); ok {
				branches = append(branches, name)
			}
		}
	}
	sort.Strings(branches)
	return branches, defaultBranch, nil
}

// sshRemote rewrites an HTTPS remote in the SSH form hosts like GitHub also accept.
func sshRemote(remote string) (string, bool) {
	u, err := url.Parse(remote)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.Port() != "" {
		return "", false
	}
	path := strings.TrimPrefix(u.Path, "/")
	if path == "" {
		return "", false
	}
	return "git@" + u.Hostname() + ":" + path, true
}

// projectOfPath names the project a project root or workspace path belongs to.
func (h *Hub) projectOfPathLocked(path string) (string, bool) {
	if id, ok := strings.CutPrefix(path, "conductor://projects/"); ok {
		_, known := h.projects[id]
		return id, known
	}
	if workspaceID, ok := workspaceIDOf(path); ok {
		w, known := h.workspaces[workspaceID]
		return w.ProjectID, known
	}
	return "", false
}

func (h *Hub) remoteRefs(ctx context.Context, remote string) remoteRefs {
	h.mu.Lock()
	cached, ok := h.refs[remote]
	h.mu.Unlock()
	if ok && h.now().Sub(cached.readAt) < refsCacheTTL {
		return cached
	}
	branches, defaultBranch, err := h.lsRemote(ctx, remote)
	if ssh, ok := sshRemote(remote); err != nil && ok {
		// Conductor often records a project's remote over HTTPS, which needs credentials many
		// machines only have for SSH.
		branches, defaultBranch, err = h.lsRemote(ctx, ssh)
	}
	if err != nil || len(branches) == 0 {
		h.log.Warn("could not list the remote's branches; offering main", "remote", remote, "error", err)
		branches, defaultBranch = []string{"main"}, "main"
	}
	refs := remoteRefs{branches: branches, defaultBranch: defaultBranch, readAt: h.now()}
	h.mu.Lock()
	h.refs[remote] = refs
	h.mu.Unlock()
	return refs
}

// ListRefs answers the base-branch picker with the remote's branches, default first.
func (h *Hub) ListRefs(ctx context.Context, payload json.RawMessage) (any, error) {
	var in struct {
		Cwd   string `json:"cwd"`
		Query string `json:"query"`
		Limit int    `json:"limit"`
	}
	if err := json.Unmarshal(payload, &in); err != nil {
		return nil, err
	}
	empty := map[string]any{"refs": []any{}, "isRepo": false, "hasPrimaryRemote": false, "nextCursor": nil, "totalCount": 0}
	h.mu.Lock()
	projectID, ok := h.projectOfPathLocked(in.Cwd)
	remote := h.projects[projectID].GitRemote
	h.mu.Unlock()
	if !ok || remote == "" {
		return empty, nil
	}
	refs := h.remoteRefs(ctx, remote)
	var out []map[string]any
	add := func(name string) {
		if in.Query == "" || strings.Contains(strings.ToLower(name), strings.ToLower(in.Query)) {
			out = append(out, map[string]any{"name": name, "current": false, "isDefault": name == refs.defaultBranch, "worktreePath": nil})
		}
	}
	if refs.defaultBranch != "" {
		add(refs.defaultBranch)
	}
	for _, name := range refs.branches {
		if name != refs.defaultBranch {
			add(name)
		}
	}
	total := len(out)
	if in.Limit > 0 && len(out) > in.Limit {
		out = out[:in.Limit]
	}
	if out == nil {
		out = []map[string]any{}
	}
	return map[string]any{"refs": out, "isRepo": true, "hasPrimaryRemote": true, "nextCursor": nil, "totalCount": total}, nil
}
