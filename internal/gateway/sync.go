package gateway

import (
	"context"
	"errors"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/transcript"
)

// Conductor has no push, so the gateway polls. A sweep lists recent workspaces and the
// sessions of those that moved; a fast poll reads the status and new messages of threads in
// use: working, waiting on a send, or just changed.
const (
	sweepInterval = 30 * time.Second
	fastInterval  = 3 * time.Second
	// Workspaces idle for longer than this are left out, which keeps the first sweep small.
	recentWindow = 30 * 24 * time.Hour
	// A workspace active this recently may have a working session, so its statuses are read.
	liveWindow = 10 * time.Minute
	// Projects rarely change, so most sweeps reuse the last list.
	projectsEvery = 10
)

// Run polls Conductor until ctx ends.
func (h *Hub) Run(ctx context.Context) {
	var backoffUntil time.Time
	sweeps := 0
	nextSweep := time.Time{}
	ticker := time.NewTicker(fastInterval)
	defer ticker.Stop()
	for {
		if now := h.now(); now.After(backoffUntil) {
			var err error
			if !now.Before(nextSweep) {
				err = h.sweep(ctx, sweeps%projectsEvery == 0)
				if err == nil {
					h.mu.Lock()
					resweep := h.resweep
					h.resweep = false
					h.mu.Unlock()
					if resweep {
						nextSweep = now
					} else {
						sweeps++
						nextSweep = now.Add(sweepInterval)
					}
				}
			}
			if err == nil {
				err = h.fastPoll(ctx)
			}
			backoffUntil = h.recordOutcome(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-h.wake:
		}
	}
}

// recordOutcome shows a Conductor failure as the providers' status and says how long to wait.
func (h *Hub) recordOutcome(err error) time.Time {
	problem := ""
	wait := time.Duration(0)
	var apiErr *conductor.APIError
	switch {
	case err == nil:
	case errors.Is(err, context.Canceled):
		return time.Time{}
	case errors.As(err, &apiErr) && apiErr.Status == 429:
		wait = max(apiErr.RetryAfter, 10*time.Second)
	case errors.As(err, &apiErr) && apiErr.Status == 401:
		problem = "Conductor refused the API key. Check api_key in the config."
		wait = time.Minute
	default:
		problem = err.Error()
		wait = 10 * time.Second
	}
	if err != nil {
		h.log.Warn("conductor poll failed", "error", err, "retryIn", wait)
	}
	h.mu.Lock()
	if h.problem != problem {
		h.problem = problem
		h.configChanged()
	}
	h.mu.Unlock()
	return h.now().Add(wait)
}

// sweep reads recent workspaces and the sessions of those that moved. Lists read before a
// change T3 made (a settle, rename or launch) are stale, so they are dropped and the sweep runs
// again on the next tick.
func (h *Hub) sweep(ctx context.Context, withProjects bool) error {
	h.mu.Lock()
	gen := h.localGen
	h.mu.Unlock()
	var projects []conductor.Project
	if withProjects {
		var err error
		if projects, err = h.api.ListProjects(ctx); err != nil {
			return err
		}
	}
	sections, err := h.api.ListSections(ctx)
	if err != nil {
		return err
	}
	// Archived workspaces are listed too: their sessions show as settled, and can be unsettled.
	workspaces, err := h.api.ListWorkspaces(ctx, conductor.WorkspaceQuery{Since: h.now().Add(-recentWindow), IncludeArchived: true})
	if err != nil {
		return err
	}

	h.mu.Lock()
	if h.localGen != gen {
		h.resweep = true
		h.mu.Unlock()
		return nil
	}
	if withProjects {
		h.projects = map[string]conductor.Project{}
		for _, p := range projects {
			h.projects[p.ID] = p
		}
	}
	h.sections = map[string]string{}
	for _, s := range sections {
		for _, id := range s.WorkspaceIDs {
			h.sections[id] = s.Name
		}
	}
	listed := map[string]bool{}
	var moved []conductor.Workspace
	for _, w := range workspaces {
		if w.State == "deleted" {
			continue
		}
		listed[w.ID] = true
		// A moved workspace is recorded only once its sessions are read, so a sweep that
		// fails part-way reads the rest next time.
		if old, ok := h.workspaces[w.ID]; !ok || h.refetch[w.ID] || old.LastActivityAt != w.LastActivityAt || old.State != w.State || old.Name != w.Name {
			moved = append(moved, w)
		} else {
			h.workspaces[w.ID] = w
		}
	}
	for id := range h.workspaces {
		if !listed[id] {
			delete(h.workspaces, id)
			delete(h.refetch, id)
			h.removeWorkspaceThreadsLocked(id)
		}
	}
	h.publishLocked()
	h.mu.Unlock()

	for _, w := range moved {
		h.mu.Lock()
		gen := h.localGen
		h.mu.Unlock()
		sessions, err := h.api.ListWorkspaceSessions(ctx, w.ID)
		if err != nil {
			return err
		}
		h.mu.Lock()
		if h.localGen != gen {
			h.refetch[w.ID] = true
			h.resweep = true
		} else {
			h.applySessionsLocked(w, sessions)
			h.workspaces[w.ID] = w
			delete(h.refetch, w.ID)
			h.publishLocked()
		}
		h.mu.Unlock()
	}
	return nil
}

func (h *Hub) removeWorkspaceThreadsLocked(workspaceID string) {
	for id, th := range h.threads {
		if th.Workspace.ID == workspaceID {
			delete(h.threads, id)
			delete(h.dirty, id)
		}
	}
}

// applySessionsLocked brings a workspace's threads in line with its session list.
func (h *Hub) applySessionsLocked(w conductor.Workspace, sessions []conductor.Session) {
	listed := map[string]bool{}
	live := w.LastActivityAt != "" && h.now().Sub(parseTime(w.LastActivityAt)) < liveWindow
	for _, s := range sessions {
		if h.store.Skipped(s.ID) {
			continue
		}
		listed[s.ID] = true
		th, ok := h.threads[s.ID]
		if !ok {
			th = &Thread{}
			h.threads[s.ID] = th
		}
		th.Session = s
		th.Workspace = w
		if live || th.Messages != nil {
			h.dirty[s.ID] = true
		}
	}
	for id, th := range h.threads {
		if th.Workspace.ID == w.ID && !listed[id] {
			delete(h.threads, id)
			delete(h.dirty, id)
		}
	}
}

func parseTime(s string) time.Time {
	t, _ := time.Parse(time.RFC3339Nano, s)
	return t
}

// fastPoll reads the threads in use. Status says whether a turn runs; new messages are read
// while it does, and once more when it stops.
func (h *Hub) fastPoll(ctx context.Context) error {
	h.mu.Lock()
	var ids []string
	for id, th := range h.threads {
		if !h.visibleLocked(th) {
			continue
		}
		// busy covers a turn Conductor has not started yet, while it still reports idle.
		if h.dirty[id] || len(th.Pending) > 0 || th.busy() {
			ids = append(ids, id)
		}
	}
	h.mu.Unlock()

	for _, id := range ids {
		status, err := h.api.GetSessionStatus(ctx, id)
		if err != nil {
			if threadOnly(err) {
				h.log.Warn("could not read a session's status", "thread", id, "error", err)
				continue
			}
			return err
		}
		h.mu.Lock()
		th, ok := h.threads[id]
		if !ok {
			h.mu.Unlock()
			continue
		}
		changed := th.Status != status.Status
		// A busy thread is read even when Conductor still says idle: a quick turn can start and
		// finish between two polls.
		read := changed || status.Status == "working" || len(th.Pending) > 0 || h.open[id] != nil || th.busy()
		th.Status = status.Status
		th.StatusError = firstNonEmpty(status.ErrorMessage, status.LastError)
		delete(h.dirty, id)
		h.publishLocked()
		h.mu.Unlock()
		if read {
			if err := h.readNewMessages(ctx, id); err != nil {
				if !threadOnly(err) {
					return err
				}
				h.log.Warn("could not read a transcript", "thread", id, "error", err)
			}
		}
		if status.Status != "working" {
			h.mu.Lock()
			if th, ok := h.threads[id]; ok && th.dropUnrecordedSends(h.now()) {
				h.publishLocked()
			}
			h.mu.Unlock()
			h.sendQueued(ctx, id)
		}
	}
	return nil
}

// loadTranscript reads a thread's whole transcript the first time a client opens it.
func (h *Hub) loadTranscript(ctx context.Context, id string) error {
	h.mu.Lock()
	th, ok := h.visibleThreadLocked(id)
	loaded := ok && th.Messages != nil
	h.mu.Unlock()
	if !ok {
		return threadNotFound(id)
	}
	if loaded {
		return nil
	}
	if err := h.readNewMessages(ctx, id); err != nil {
		var apiErr *conductor.APIError
		if errors.As(err, &apiErr) {
			return failure("OrchestrationV2GetThreadProjectionError", map[string]any{"threadId": id, "message": apiErr.Message})
		}
		return err
	}
	h.mu.Lock()
	h.dirty[id] = true
	h.mu.Unlock()
	h.poke()
	return nil
}

// readNewMessages appends the messages after the last one the gateway holds. Conductor's
// transcripts only grow, so the gateway never re-reads what it has.
func (h *Hub) readNewMessages(ctx context.Context, id string) error {
	h.mu.Lock()
	th, ok := h.threads[id]
	after := ""
	if ok && len(th.Messages) > 0 {
		after = th.Messages[len(th.Messages)-1].ID
	}
	h.mu.Unlock()
	if !ok {
		return nil
	}
	messages, err := h.api.ListMessages(ctx, id, after)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	th, ok = h.threads[id]
	if !ok {
		return nil
	}
	if th.Messages == nil {
		th.Messages = []conductor.Message{}
	}
	// Two reads can overlap, such as a client opening a thread during a poll.
	held := make(map[string]bool, len(th.Messages))
	for _, m := range th.Messages {
		held[m.ID] = true
	}
	for _, m := range messages {
		if !held[m.ID] {
			th.Messages = append(th.Messages, m)
			held[m.ID] = true
		}
	}
	th.settleArrivals()
	h.publishLocked()
	return nil
}

// settleArrivals drops the sends the transcript now shows, remembering which prompt each one
// became. Conductor gives a prompt its own id, so a send is matched by its text, among prompts
// that arrived after it was sent and that no other send has claimed.
func (th *Thread) settleArrivals() {
	if len(th.Pending) == 0 {
		return
	}
	claimed := map[string]bool{}
	for conductorID := range th.Aliases {
		claimed[conductorID] = true
	}
	var prompts []transcript.UserMessage
	for _, turn := range transcript.Parse(th.Messages) {
		if turn.User != nil && !claimed[turn.User.MessageID] {
			prompts = append(prompts, *turn.User)
		}
	}
	var kept []Pending
	for _, p := range th.Pending {
		sent := parseTime(p.At).Add(-time.Minute)
		matched := false
		for i, prompt := range prompts {
			if prompt.MessageID == "" {
				continue
			}
			if prompt.MessageID == p.MessageID || (prompt.Text == p.Text && !parseTime(prompt.At).Before(sent)) {
				if prompt.MessageID != p.MessageID {
					if th.Aliases == nil {
						th.Aliases = map[string]string{}
					}
					th.Aliases[prompt.MessageID] = p.MessageID
				}
				prompts[i].MessageID = ""
				matched = true
				break
			}
		}
		if !matched {
			kept = append(kept, p)
		}
	}
	th.Pending = kept
}

// PollOnce runs one sweep and one fast poll. Tests drive the hub with it instead of Run.
func (h *Hub) PollOnce(ctx context.Context) error {
	if err := h.sweep(ctx, true); err != nil {
		return err
	}
	return h.fastPoll(ctx)
}

// threadOnly says an error concerns one session, not Conductor as a whole, so polling the
// other threads goes on.
func threadOnly(err error) bool {
	var apiErr *conductor.APIError
	return errors.As(err, &apiErr) && apiErr.Status >= 400 && apiErr.Status < 500 && apiErr.Status != 401 && apiErr.Status != 429
}

// A send Conductor accepted but never recorded, such as one dropped by a cancel, would keep
// the thread busy for ever; once the agent is idle this long after it, it is let go.
const unrecordedSendGrace = 2 * time.Minute

func (th *Thread) dropUnrecordedSends(now time.Time) bool {
	kept := th.Pending[:0]
	dropped := false
	for _, p := range th.Pending {
		if !p.Queued && now.Sub(parseTime(p.At)) > unrecordedSendGrace {
			dropped = true
			continue
		}
		kept = append(kept, p)
	}
	th.Pending = kept
	return dropped
}
