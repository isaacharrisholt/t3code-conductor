package gateway

import (
	"context"
	"encoding/json"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
)

// What T3 asks about a thread's checkout. A Conductor workspace's checkout lives on Conductor's
// machines, so the gateway knows its branch and setup progress but not its files.

// vcsLocal is the local half of a VCS status. A workspace path shows the workspace's branch, and
// a project root the repository without one. The working tree always reads clean: the gateway
// cannot see it, and T3 offers no git actions on a clean tree.
func (h *Hub) vcsLocal(cwd string) map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	status := map[string]any{
		"isRepo": false, "sourceControlProvider": nil, "hasPrimaryRemote": false, "isDefaultRef": false,
		"refName": nil, "hasWorkingTreeChanges": false,
		"workingTree":   map[string]any{"rootPath": nil, "files": []any{}, "insertions": 0, "deletions": 0},
		"branchChanges": nil,
	}
	projectID, ok := h.projectOfPathLocked(cwd)
	if !ok {
		return status
	}
	status["isRepo"] = true
	status["hasPrimaryRemote"] = h.projects[projectID].GitRemote != ""
	// T3 compares checkout roots to tell a worktree from the project's own checkout.
	root := projectRoot(projectID)
	if workspaceID, ok := workspaceIDOf(cwd); ok {
		status["refName"] = h.workspaces[workspaceID].Name
		root = workspacePath(workspaceID)
	}
	status["workingTree"].(map[string]any)["rootPath"] = root
	return status
}

// RefreshVcsStatus answers vcs.refreshStatus: the local status with an unknown remote flattened
// into it.
func (h *Hub) RefreshVcsStatus(_ context.Context, payload json.RawMessage) (any, error) {
	var in struct {
		Cwd string `json:"cwd"`
	}
	if err := json.Unmarshal(payload, &in); err != nil {
		return nil, err
	}
	status := h.vcsLocal(in.Cwd)
	status["hasUpstream"] = false
	status["aheadCount"] = 0
	status["behindCount"] = 0
	status["pr"] = nil
	return status, nil
}

// StreamVcsStatus answers subscribeVcsStatus with one snapshot. Nothing the gateway can see
// changes afterwards.
func (h *Hub) StreamVcsStatus(ctx context.Context, payload json.RawMessage, emit func(...any) error) error {
	var in struct {
		Cwd string `json:"cwd"`
	}
	if err := json.Unmarshal(payload, &in); err != nil {
		return err
	}
	if err := emit(map[string]any{"_tag": "snapshot", "local": h.vcsLocal(in.Cwd), "remote": nil}); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

// settingUp says Conductor is still preparing a workspace's machine.
func settingUp(state string) bool { return state == "initializing" || state == "updating" }

// StreamWorktreeSetup answers subscribeWorktreeSetup. A thread whose workspace is ready has no
// setup to show (null). One whose workspace is still being prepared shows Conductor's progress,
// read from the workspace's status until it is ready.
func (h *Hub) StreamWorktreeSetup(ctx context.Context, payload json.RawMessage, emit func(...any) error) error {
	var in struct {
		ThreadID string `json:"threadId"`
	}
	if err := json.Unmarshal(payload, &in); err != nil {
		return err
	}
	h.mu.Lock()
	th, ok := h.visibleThreadLocked(in.ThreadID)
	var w conductor.Workspace
	if ok {
		w = th.Workspace
	}
	h.mu.Unlock()
	if !ok || !settingUp(w.State) {
		if err := emit(nil); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	}

	sequence := 0
	last := ""
	status := conductor.WorkspaceStatus{Status: w.State, LifecycleStep: w.LifecycleStep}
	ticker := time.NewTicker(h.setupInterval)
	defer ticker.Stop()
	for {
		setup := worktreeSetup(in.ThreadID, w, status, h.nowString())
		// Only changes go out; the sequence lets T3 drop a stale one.
		if encoded, _ := json.Marshal(setup); string(encoded) != last {
			last = string(encoded)
			sequence++
			setup["sequence"] = sequence
			if err := emit(setup); err != nil {
				return err
			}
		}
		if setup["phase"] != "running" {
			<-ctx.Done()
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		next, err := h.api.GetWorkspaceStatus(ctx, w.ID)
		if err != nil {
			// The next tick tries again; the setup view keeps its last state meanwhile.
			h.log.Debug("could not read a workspace's status", "workspace", w.ID, "error", err)
			continue
		}
		status = next
		if !settingUp(status.Status) {
			h.updateWorkspace(w.ID, func(w *conductor.Workspace) {
				w.State = status.Status
				w.LifecycleStep = ""
			})
		}
	}
}

// worktreeSetup is T3's view of a workspace being prepared: getting the code ready, then the
// repository's setup script. Its sequence is left to the caller.
func worktreeSetup(threadID string, w conductor.Workspace, status conductor.WorkspaceStatus, now string) map[string]any {
	phase := "running"
	var endedAt any
	switch {
	case status.ErrorMessage != "" || status.Status == "deleted" || status.Status == "archived":
		phase = "failed"
		endedAt = now
	case !settingUp(status.Status):
		phase = "done"
		endedAt = now
	}
	checkout, script := "running", "pending"
	if status.LifecycleStep == "setting_up" {
		checkout, script = "done", "running"
	}
	switch phase {
	case "done":
		checkout, script = "done", "done"
	case "failed":
		if script == "running" {
			script = "failed"
		} else {
			checkout = "failed"
		}
	}
	stage := func(id, status, detail string) map[string]any {
		var d any
		if status == "running" && detail != "" {
			d = detail
		}
		return map[string]any{"id": id, "status": status, "startedAt": nil, "endedAt": nil, "percent": nil, "detail": d, "tail": []string{}}
	}
	var setupError any
	if phase == "failed" {
		setupError = firstNonEmpty(status.ErrorMessage, "Conductor could not prepare the workspace.")
	}
	return map[string]any{
		"threadId": threadID, "phase": phase, "startedAt": firstNonEmpty(w.CreatedAt, now), "endedAt": endedAt,
		"branch": w.Name, "baseRef": nil, "worktreePath": workspacePath(w.ID), "setupScript": nil,
		"stages": []map[string]any{
			stage("checkout", checkout, lifecycleDetail[status.LifecycleStep]),
			stage("setup-script", script, "Running the repository's setup"),
		},
		"error": setupError,
	}
}

var lifecycleDetail = map[string]string{
	"building_snapshot": "Building the workspace image",
	"preparing":         "Preparing the workspace",
	"updating":          "Updating the workspace",
}
