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

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
)

// Conductor does not list a repository's branches, so the base-branch picker reads them from
// the project's remote with the git and credentials of the machine the gateway runs on.
const refsCacheTTL = 5 * time.Minute

// A remote that could not be read is tried again this soon.
const refsRetryTTL = 30 * time.Second

type remoteRefs struct {
	branches []string
	// Empty when the remote did not say.
	defaultBranch string
	readAt        time.Time
	ttl           time.Duration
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
	if ok && h.now().Sub(cached.readAt) < cached.ttl {
		return cached
	}
	// The listing finishes even when the picker that asked closes first, so its result is
	// there for the next one.
	listCtx := context.WithoutCancel(ctx)
	branches, defaultBranch, err := h.lsRemote(listCtx, remote)
	if ssh, ok := sshRemote(remote); err != nil && ok {
		// Conductor often records a project's remote over HTTPS, which needs credentials many
		// machines only have for SSH.
		branches, defaultBranch, err = h.lsRemote(listCtx, ssh)
	}
	ttl := refsCacheTTL
	if err != nil || len(branches) == 0 {
		h.log.Warn("could not list the remote's branches; offering main", "remote", remote, "error", err)
		branches, defaultBranch, ttl = []string{"main"}, "main", refsRetryTTL
	}
	refs := remoteRefs{branches: branches, defaultBranch: defaultBranch, readAt: h.now(), ttl: ttl}
	h.mu.Lock()
	h.refs[remote] = refs
	h.mu.Unlock()
	return refs
}

// worktreesLocked lists a project's Conductor workspaces as T3 sees worktrees: live ones with a
// thread T3 may see, most recently active first, one per branch.
func (h *Hub) worktreesLocked(projectID string) []conductor.Workspace {
	byID := map[string]conductor.Workspace{}
	for _, th := range h.threads {
		w, ok := h.workspaces[th.Workspace.ID]
		if ok && w.ProjectID == projectID && w.State != "archived" && h.visibleLocked(th) {
			byID[w.ID] = w
		}
	}
	var out []conductor.Workspace
	for _, w := range byID {
		out = append(out, w)
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].LastActivityAt != out[b].LastActivityAt {
			return out[a].LastActivityAt > out[b].LastActivityAt
		}
		return out[a].ID < out[b].ID
	})
	seen := map[string]bool{}
	kept := out[:0]
	for _, w := range out {
		if !seen[w.Name] {
			seen[w.Name] = true
			kept = append(kept, w)
		}
	}
	return kept
}

// ListRefs answers the branch picker. Each Conductor workspace shows as a branch checked out in
// a worktree, which T3 offers to start a thread in; the remote's branches, default first, are
// the bases for a new workspace.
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
	worktrees := h.worktreesLocked(projectID)
	h.mu.Unlock()
	if !ok || remote == "" {
		return empty, nil
	}
	refs := h.remoteRefs(ctx, remote)
	var out []map[string]any
	add := func(name string, worktreePath any, current bool) {
		if in.Query == "" || strings.Contains(strings.ToLower(name), strings.ToLower(in.Query)) {
			out = append(out, map[string]any{"name": name, "current": current, "isDefault": name == refs.defaultBranch, "worktreePath": worktreePath})
		}
	}
	checkedOut := map[string]bool{}
	for _, w := range worktrees {
		checkedOut[w.Name] = true
	}
	if refs.defaultBranch != "" && !checkedOut[refs.defaultBranch] {
		add(refs.defaultBranch, nil, false)
	}
	for _, w := range worktrees {
		path := workspacePath(w.ID)
		add(w.Name, path, path == in.Cwd)
	}
	for _, name := range refs.branches {
		if name != refs.defaultBranch && !checkedOut[name] {
			add(name, nil, false)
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
