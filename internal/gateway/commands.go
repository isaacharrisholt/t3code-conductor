package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/rpc"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

func failure(tag string, fields map[string]any) error {
	value := map[string]any{"_tag": tag}
	for k, v := range fields {
		value[k] = v
	}
	return rpc.Fail(value)
}

type command struct {
	Type      string `json:"type"`
	CommandID string `json:"commandId"`
	ThreadID  string `json:"threadId"`
	MessageID string `json:"messageId"`
	RunID     string `json:"runId"`
	Text      string `json:"text"`
	// Files T3 uploaded for the message.
	Attachments []attachmentRef `json:"attachments"`
	Title       *string         `json:"title"`
	VisitedAt   string          `json:"visitedAt"`
	// Where a pinned thread goes among the pins.
	OrderKey string `json:"orderKey"`
	// Stop holds the queue until the person resumes it.
	HoldQueue bool `json:"holdQueue"`
}

func dispatchError(c command, message string) error {
	return failure("OrchestrationV2DispatchCommandError", map[string]any{
		"commandId": c.CommandID, "commandType": c.Type, "message": message,
	})
}

// conductorMessage says why Conductor refused, in its own words when it gave some.
func conductorMessage(err error) string {
	var apiErr *conductor.APIError
	if errors.As(err, &apiErr) {
		return apiErr.Message
	}
	return err.Error()
}

// Dispatch runs one orchestration command against Conductor. A refused command is logged,
// since T3 shows the reason only briefly.
func (h *Hub) Dispatch(ctx context.Context, payload json.RawMessage) (_ any, err error) {
	var c command
	if err := json.Unmarshal(payload, &c); err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			h.log.Warn("command failed", "type", c.Type, "thread", c.ThreadID, "error", err)
		}
	}()
	h.knownThread(ctx, c.ThreadID)
	h.mu.Lock()
	th, ok := h.visibleThreadLocked(c.ThreadID)
	var sessionID, workspaceID string
	if ok {
		sessionID, workspaceID = th.Session.ID, th.Workspace.ID
	}
	h.mu.Unlock()
	if !ok {
		return nil, dispatchError(c, "This Conductor session is not available.")
	}

	switch c.Type {
	case "message.dispatch":
		err = h.send(ctx, c)
	case "queued-run.cancel":
		err = h.editQueued(c, true)
	case "queued-run.edit":
		err = h.editQueued(c, false)
	case "queue.resume", "queued-run.start":
		h.update(c.ThreadID, func(th *Thread) { th.QueueHeld = false })
		h.markDirty(c.ThreadID)
	case "run.interrupt", "thread.stop":
		if c.HoldQueue {
			h.update(c.ThreadID, func(th *Thread) { th.QueueHeld = true })
		}
		err = h.api.CancelSession(ctx, sessionID)
		h.markDirty(c.ThreadID)
	case "thread.settle", "thread.archive":
		err = h.setSettled(ctx, sessionID, workspaceID, true)
	case "thread.unsettle", "thread.unarchive":
		err = h.setSettled(ctx, sessionID, workspaceID, false)
	case "thread.pin", "thread.unpin":
		err = h.setPinned(ctx, workspaceID, c.Type == "thread.pin")
		if err == nil {
			// T3 places a new pin; an unpinned thread forgets its place.
			err = h.store.SetPinOrder(c.ThreadID, c.OrderKey)
			h.update(c.ThreadID, func(*Thread) {})
		}
	case "thread.pin.reorder":
		err = h.store.SetPinOrder(c.ThreadID, c.OrderKey)
		h.update(c.ThreadID, func(*Thread) {})
	case "thread.metadata.update":
		if c.Title != nil && strings.TrimSpace(*c.Title) != "" {
			if err = h.api.RenameSession(ctx, sessionID, *c.Title); err == nil {
				h.changed(c.ThreadID, func(th *Thread) { th.Session.Name = *c.Title })
			}
		}
	case "thread.visit":
		if _, perr := time.Parse(time.RFC3339Nano, c.VisitedAt); perr != nil {
			return nil, dispatchError(c, fmt.Sprintf("The visit time %q is not a valid timestamp.", c.VisitedAt))
		}
		err = h.store.Visit(c.ThreadID, c.VisitedAt)
		h.update(c.ThreadID, func(*Thread) {})
	case "thread.mark-unread":
		err = h.markUnread(c)
	case "thread.delete":
		return nil, dispatchError(c, "Conductor sessions cannot be deleted. Settle the thread to archive its session instead.")
	case "thread.model-selection.set", "provider.switch":
		return nil, dispatchError(c, "A Conductor session keeps the model it started with. Start a new thread to use another model.")
	default:
		return nil, dispatchError(c, fmt.Sprintf("Conductor threads do not support %s.", c.Type))
	}
	if err != nil {
		var f *rpc.Failure
		if errors.As(err, &f) {
			return nil, err
		}
		return nil, dispatchError(c, conductorMessage(err))
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return map[string]int{"sequence": h.seq}, nil
}

// markUnread sets the read watermark to just before the latest turn ended, as T3's own server
// does. T3 shows a thread unread when its latest turn ended after the last visit, so clearing
// the watermark instead would read as never visited, which T3 never shows unread. The row
// leaves out when the turn ended, so T3 takes it to be the row's updatedAt.
func (h *Hub) markUnread(c command) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	th, ok := h.threads[c.ThreadID]
	if !ok {
		return dispatchError(c, "This Conductor session is not available.")
	}
	row := th.Shell(th.Workspace.ProjectID)
	if row.LatestRunID == nil || row.ActiveRunID != nil {
		return dispatchError(c, "This thread has no finished turn to mark unread.")
	}
	ended, err := time.Parse(time.RFC3339Nano, row.UpdatedAt)
	if err != nil {
		return err
	}
	if err := h.store.RewindVisit(c.ThreadID, ended.Add(-time.Millisecond).UTC().Format("2006-01-02T15:04:05.000Z")); err != nil {
		return err
	}
	h.publishLocked()
	return nil
}

func (h *Hub) update(threadID string, change func(*Thread)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if th, ok := h.threads[threadID]; ok {
		change(th)
	}
	h.publishLocked()
}

// changed applies a change T3 made in Conductor. Sweep lists read before it are stale.
func (h *Hub) changed(threadID string, change func(*Thread)) {
	h.mu.Lock()
	h.localGen++
	h.mu.Unlock()
	h.update(threadID, change)
}

func (h *Hub) markDirty(threadID string) {
	h.mu.Lock()
	h.dirty[threadID] = true
	h.mu.Unlock()
	h.poke()
}

// busy says Conductor has a turn for the thread: running, starting, or sent and not yet seen.
func (th *Thread) busy() bool {
	if th.Status == "working" {
		return true
	}
	for _, p := range th.Pending {
		if !p.Queued {
			return true
		}
	}
	_, runs := th.runsOf()
	for i := len(runs) - 1; i >= 0; i-- {
		if !runs[i].queued {
			return isActiveRun(runs[i].status)
		}
	}
	return false
}

func (th *Thread) removePending(messageID string) {
	for i, p := range th.Pending {
		if p.MessageID == messageID {
			th.Pending = append(th.Pending[:i], th.Pending[i+1:]...)
			return
		}
	}
}

// send posts a message, or queues it while a turn runs. The thread shows it as a run at once;
// a refused send is undone so the client keeps the draft.
func (h *Hub) send(ctx context.Context, c command) error {
	if strings.TrimSpace(c.Text) == "" && len(c.Attachments) == 0 {
		return dispatchError(c, "Conductor needs some text to send.")
	}
	files := filesOf(c.Attachments)
	h.mu.Lock()
	th, ok := h.threads[c.ThreadID]
	if !ok {
		h.mu.Unlock()
		return dispatchError(c, "This Conductor session is not available.")
	}
	queued := th.busy() || th.QueueHeld
	th.Pending = append(th.Pending, Pending{MessageID: c.MessageID, Text: c.Text, Attachments: files, At: h.nowString(), Queued: queued})
	h.publishLocked()
	h.mu.Unlock()
	if queued {
		h.markDirty(c.ThreadID)
		return nil
	}
	if err := h.deliver(ctx, c.ThreadID, c.MessageID, c.Text, files); err != nil {
		h.update(c.ThreadID, func(th *Thread) { th.removePending(c.MessageID) })
		return err
	}
	h.markDirty(c.ThreadID)
	return nil
}

// The kind of Conductor's Pinned section.
const pinnedKind = "pinned"

// setPinned pins or unpins a thread's workspace, the only thing Conductor pins. Every thread in
// the workspace follows. Unpinning leaves the workspace in no section.
func (h *Hub) setPinned(ctx context.Context, workspaceID string, pin bool) error {
	h.mu.Lock()
	pinned := h.pinnedSection
	already := h.sections[workspaceID].Kind == pinnedKind
	h.mu.Unlock()
	if pin == already {
		return nil
	}
	if pin && pinned.ID == "" {
		return errors.New("Conductor has no Pinned section to pin to.")
	}
	sectionID := ""
	if pin {
		sectionID = pinned.ID
	}
	if err := h.api.SetWorkspaceSection(ctx, workspaceID, sectionID); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.localGen++
	if pin {
		h.sections[workspaceID] = pinned
	} else {
		delete(h.sections, workspaceID)
	}
	h.publishLocked()
	return nil
}

// sendQueued sends the next queued message once the thread is free.
func (h *Hub) sendQueued(ctx context.Context, threadID string) {
	h.mu.Lock()
	th, ok := h.threads[threadID]
	// A settled thread's session is archived; a message would reopen it.
	if !ok || th.busy() || th.QueueHeld || th.settledAt() != nil {
		h.mu.Unlock()
		return
	}
	var next *Pending
	for i := range th.Pending {
		if th.Pending[i].Queued {
			next = &th.Pending[i]
			break
		}
	}
	if next == nil {
		h.mu.Unlock()
		return
	}
	next.Queued = false
	next.At = h.nowString()
	messageID, text, files := next.MessageID, next.Text, next.Attachments
	h.publishLocked()
	h.mu.Unlock()
	if err := h.deliver(ctx, threadID, messageID, text, files); err != nil {
		h.log.Warn("could not send a queued message", "thread", threadID, "error", err)
		var apiErr *conductor.APIError
		passing := !errors.As(err, &apiErr) || apiErr.Status == 0 || apiErr.Status == 429 || apiErr.Status >= 500
		h.update(threadID, func(th *Thread) {
			if !passing {
				th.removePending(messageID)
				return
			}
			// Conductor keeps one copy per message id, so the next try is safe.
			for i := range th.Pending {
				if th.Pending[i].MessageID == messageID {
					th.Pending[i].Queued = true
				}
			}
		})
	}
}

// editQueued changes or drops a message still waiting in the gateway's queue.
func (h *Hub) editQueued(c command, drop bool) error {
	messageID := messageIDOfRun(c.ThreadID, c.RunID)
	h.mu.Lock()
	defer h.mu.Unlock()
	th, ok := h.threads[c.ThreadID]
	if !ok {
		return dispatchError(c, "This Conductor session is not available.")
	}
	for i := range th.Pending {
		p := &th.Pending[i]
		if p.MessageID != messageID || !p.Queued {
			continue
		}
		if drop {
			th.removePending(messageID)
		} else {
			p.Text = c.Text
			if c.Attachments != nil {
				p.Attachments = filesOf(c.Attachments)
			}
		}
		h.publishLocked()
		return nil
	}
	return dispatchError(c, "That message has already gone to Conductor.")
}

// setSettled archives or unarchives a session. A workspace archives once all of its sessions
// are settled, and unarchives before one of them is reopened.
func (h *Hub) setSettled(ctx context.Context, sessionID, workspaceID string, settled bool) error {
	h.mu.Lock()
	h.localGen++
	h.mu.Unlock()
	if !settled {
		h.mu.Lock()
		archived := h.workspaces[workspaceID].State == "archived"
		h.mu.Unlock()
		if archived {
			if err := ignoringNoop(h.api.SetWorkspaceArchived(ctx, workspaceID, false)); err != nil {
				return err
			}
			h.updateWorkspace(workspaceID, func(w *conductor.Workspace) { w.State = "ready" })
		}
	}
	if err := ignoringNoop(h.api.SetSessionArchived(ctx, sessionID, settled)); err != nil {
		return err
	}
	at := ""
	if settled {
		at = h.nowString()
	}
	h.changed(sessionID, func(th *Thread) { th.Session.ArchivedAt = at })
	if !settled {
		return nil
	}
	h.mu.Lock()
	allSettled := true
	for _, th := range h.threads {
		if th.Workspace.ID == workspaceID && th.Session.ArchivedAt == "" {
			allSettled = false
		}
	}
	h.mu.Unlock()
	if !allSettled {
		return nil
	}
	if err := ignoringNoop(h.api.SetWorkspaceArchived(ctx, workspaceID, true)); err != nil {
		return err
	}
	h.updateWorkspace(workspaceID, func(w *conductor.Workspace) { w.State = "archived" })
	return nil
}

func (h *Hub) updateWorkspace(workspaceID string, change func(*conductor.Workspace)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.localGen++
	if w, ok := h.workspaces[workspaceID]; ok {
		change(&w)
		h.workspaces[workspaceID] = w
		for _, th := range h.threads {
			if th.Workspace.ID == workspaceID {
				th.Workspace = w
			}
		}
	}
	h.publishLocked()
}

// ignoringNoop treats Conductor's 404 (already gone) and 409 (already in that state) as done.
func ignoringNoop(err error) error {
	var apiErr *conductor.APIError
	if errors.As(err, &apiErr) && (apiErr.Status == 404 || apiErr.Status == 409) {
		return nil
	}
	return err
}

type launchInput struct {
	CommandID string `json:"commandId"`
	// The id the client gave the thread, which it keeps using. Conductor takes it as the
	// session id, so the two never need mapping.
	ThreadID          string            `json:"threadId"`
	ProjectID         string            `json:"projectId"`
	Title             string            `json:"title"`
	ModelSelection    t3.ModelSelection `json:"modelSelection"`
	WorkspaceStrategy struct {
		Type         string `json:"type"`
		WorktreePath string `json:"worktreePath"`
		BaseRef      string `json:"baseRef"`
		Branch       string `json:"branch"`
	} `json:"workspaceStrategy"`
	InitialMessage *struct {
		MessageID   string          `json:"messageId"`
		Text        string          `json:"text"`
		Attachments []attachmentRef `json:"attachments"`
	} `json:"initialMessage"`
}

// Launch starts a thread: a new session in an existing workspace, or a new workspace, whose
// first session becomes the thread.
func (h *Hub) Launch(ctx context.Context, payload json.RawMessage) (any, error) {
	var in launchInput
	if err := json.Unmarshal(payload, &in); err != nil {
		return nil, err
	}
	refuse := func(message string) error {
		return failure("OrchestrationV2ThreadLaunchError", map[string]any{
			"commandId": in.CommandID, "projectId": in.ProjectID, "message": message,
		})
	}
	if in.InitialMessage == nil || (strings.TrimSpace(in.InitialMessage.Text) == "" && len(in.InitialMessage.Attachments) == 0) {
		return nil, refuse("Conductor starts a session with a message. Type one first.")
	}
	messageID := in.InitialMessage.MessageID
	if messageID == "" {
		messageID = newUUID()
	}
	choice := modelChoice(in.ModelSelection)
	if choice.Model == "" {
		choice.Model = defaultModel
		choice.Agent = agentForModel(defaultModel).Name
	}

	h.mu.Lock()
	_, knownProject := h.projects[in.ProjectID]
	h.mu.Unlock()
	if !knownProject {
		return nil, refuse("This project is not in Conductor.")
	}

	h.mu.Lock()
	if existing, ok := h.threads[in.ThreadID]; ok && in.ThreadID != "" {
		// A retry after a lost socket: the thread already started.
		defer h.mu.Unlock()
		return map[string]any{"threadId": in.ThreadID, "projection": existing.Projection(existing.Workspace.ProjectID), "resumed": true, "sequence": h.seq}, nil
	}
	h.mu.Unlock()

	var workspace conductor.Workspace
	if workspaceID, ok := workspaceIDOf(in.WorkspaceStrategy.WorktreePath); ok && in.WorkspaceStrategy.Type == "existing_worktree" {
		h.mu.Lock()
		w, known := h.workspaces[workspaceID]
		h.mu.Unlock()
		if !known {
			return nil, refuse("That Conductor workspace is no longer available.")
		}
		// T3 offers the workspaces of settled threads too.
		if w.State == "archived" {
			if err := ignoringNoop(h.api.SetWorkspaceArchived(ctx, w.ID, false)); err != nil {
				return nil, refuse(conductorMessage(err))
			}
			h.updateWorkspace(w.ID, func(w *conductor.Workspace) { w.State = "ready" })
			w.State = "ready"
		}
		workspace = w
	} else {
		// Any other choice gets a new workspace. Conductor opens it with a session of its own;
		// the thread starts one under the client's id instead, so that one is archived.
		created, err := h.api.CreateWorkspace(ctx, conductor.CreateWorkspaceInput{
			ProjectID:   in.ProjectID,
			Branch:      strings.TrimPrefix(in.WorkspaceStrategy.BaseRef, "origin/"),
			ModelChoice: choice,
		})
		if err != nil {
			return nil, refuse(conductorMessage(err))
		}
		if err := h.store.Skip(created.SessionID); err != nil {
			h.log.Warn("could not record a skipped session", "error", err)
		}
		if err := ignoringNoop(h.api.SetSessionArchived(ctx, created.SessionID, true)); err != nil {
			h.log.Warn("could not archive a new workspace's first session", "workspace", created.WorkspaceID, "error", err)
		}
		workspace, err = h.api.GetWorkspace(ctx, created.WorkspaceID)
		if err != nil {
			// The workspace exists; its name arrives with the next sweep.
			now := h.nowString()
			workspace = conductor.Workspace{ID: created.WorkspaceID, Name: "New workspace", State: "initializing", CreatedAt: now, LastActivityAt: now}
		}
		workspace.ProjectID = firstNonEmpty(workspace.ProjectID, in.ProjectID)
	}
	// Conductor takes files only into a session that exists, so a first message with files
	// follows the session instead of starting it.
	files := filesOf(in.InitialMessage.Attachments)
	create := conductor.CreateSessionInput{WorkspaceID: workspace.ID, SessionID: in.ThreadID, Name: in.Title, ModelChoice: choice}
	if len(files) == 0 {
		create.MessageID, create.Message = messageID, in.InitialMessage.Text
	}
	session, err := h.api.CreateSession(ctx, create)
	if err != nil {
		return nil, refuse(conductorMessage(err))
	}
	sessionID := session.ID
	if len(files) > 0 {
		if err := h.deliver(ctx, sessionID, messageID, in.InitialMessage.Text, files); err != nil {
			return nil, refuse(conductorMessage(err))
		}
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.workspaces[workspace.ID]; !ok {
		h.workspaces[workspace.ID] = workspace
	}
	// Conductor's answer may leave out what the thread asked for.
	session.Name = firstNonEmpty(session.Name, in.Title)
	session.Model = firstNonEmpty(session.Model, choice.Model)
	session.Effort = firstNonEmpty(session.Effort, choice.Effort)
	if choice.FastMode != nil {
		session.FastMode = *choice.FastMode
	}
	th := &Thread{
		Session:   session,
		Workspace: h.workspaces[workspace.ID],
		Messages:  []conductor.Message{},
		Pending:   []Pending{{MessageID: messageID, Text: in.InitialMessage.Text, Attachments: files, At: h.nowString()}},
	}
	h.threads[sessionID] = th
	h.localGen++
	h.dirty[sessionID] = true
	h.publishLocked()
	h.poke()
	return map[string]any{
		"threadId":   sessionID,
		"projection": th.Projection(in.ProjectID),
		"resumed":    false,
		"sequence":   h.seq,
	}, nil
}
