package gateway

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
	"github.com/isaacharrisholt/t3code-conductor/internal/transcript"
)

// Thread is one Conductor session as the gateway sees it. A session is a T3 thread; its
// workspace is the thread's worktree.
type Thread struct {
	Session   conductor.Session
	model     *model
	Workspace conductor.Workspace
	// idle | working | error. Empty until read; Conductor has no list of statuses.
	Status      string
	StatusError string
	// Nil until the transcript is first read.
	Messages []conductor.Message
	// Messages hold only the transcript's end, read for the sidebar. Opening the thread reads
	// the rest.
	Partial bool
	// The transcript as last parsed; see parsed.
	parse *parsedTranscript
	// Messages sent from T3 that Conductor's transcript does not show yet.
	Pending []Pending
	// When a T3 client last opened the thread.
	VisitedAt string
	// The workspace is in Conductor's Pinned section. Pins belong to workspaces there, so every
	// thread in one shows pinned.
	Pinned bool
	// Where T3 placed the thread among the pins; empty when it never placed it.
	PinOrderKey string
	// Set by Stop: queued messages wait until T3 resumes the queue.
	QueueHeld bool
	// T3's id for each prompt it sent, by the id Conductor gave the prompt. Conductor keeps
	// its own id, and T3 keys the run it shows on its own.
	Aliases map[string]string
}

type Pending struct {
	MessageID   string
	Text        string
	Attachments []transcript.Attachment
	At          string
	// Held by the gateway until the running turn ends; Conductor takes one turn at a time.
	Queued bool
}

const workspaceScheme = "conductor://workspaces/"

func workspacePath(workspaceID string) string { return workspaceScheme + url.PathEscape(workspaceID) }

// workspaceIDOf reads a workspace id back from a thread's worktree path.
func workspaceIDOf(path string) (string, bool) {
	rest, ok := strings.CutPrefix(path, workspaceScheme)
	if !ok || rest == "" {
		return "", false
	}
	id, err := url.PathUnescape(rest)
	return id, err == nil
}

func projectRoot(projectID string) string { return "conductor://projects/" + url.PathEscape(projectID) }

// Ordinals leave room for every entry of a turn, so a turn gaining entries never reorders
// the turns before it.
const turnOrdinalStride = 100_000

func (th *Thread) title() string {
	if th.Session.Name != "" {
		return th.Session.Name
	}
	return th.Workspace.Name
}

// settledAt is when the thread settled: its session or its whole workspace was archived.
func (th *Thread) settledAt() *string {
	if th.Session.ArchivedAt != "" {
		return t3.Ptr(th.Session.ArchivedAt)
	}
	if th.Workspace.State == "archived" {
		return t3.Ptr(firstNonEmpty(th.Workspace.LastActivityAt, th.Workspace.CreatedAt))
	}
	return nil
}

func (th *Thread) createdAt() string {
	return firstNonEmpty(th.Workspace.CreatedAt, epoch)
}

// updatedAt is when the thread last changed. It comes from the session's own transcript, not
// its workspace's activity, which moves whenever any session in the workspace works: T3 reads
// an idle thread's updatedAt as when its latest turn ended, so a sibling's turn would show this
// thread unread again. Until its transcript is read the thread has no turns to be unread, and
// the workspace's activity orders it in the sidebar.
func (th *Thread) updatedAt() string {
	latest := later(th.createdAt(), th.Session.ArchivedAt)
	if th.Messages == nil {
		latest = later(latest, th.Workspace.LastActivityAt)
	}
	for _, m := range th.Messages {
		latest = later(latest, m.ReceivedAt)
	}
	for _, p := range th.Pending {
		latest = later(latest, p.At)
	}
	return latest
}

const epoch = "1970-01-01T00:00:00.000Z"

func later(a, b string) string {
	ta, errA := time.Parse(time.RFC3339Nano, a)
	tb, errB := time.Parse(time.RFC3339Nano, b)
	switch {
	case errB != nil:
		return a
	case errA != nil || tb.After(ta):
		return b
	}
	return a
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func (th *Thread) appThread(projectID string, sel t3.ModelSelection) t3.AppThread {
	id := th.Session.ID
	settled := th.settledAt()
	thread := t3.AppThread{
		CreatedBy:              "user",
		CreationSource:         "provider",
		ID:                     id,
		ProjectID:              projectID,
		Title:                  th.title(),
		ProviderInstanceID:     sel.InstanceID,
		ModelSelection:         sel,
		RuntimeMode:            "full-access",
		InteractionMode:        "default",
		Branch:                 t3.Ptr(th.Workspace.Name),
		WorktreePath:           t3.Ptr(workspacePath(th.Workspace.ID)),
		ActiveProviderThreadID: t3.Ptr(providerThreadID(id)),
		Lineage:                t3.Lineage{RootThreadID: id},
		CreatedAt:              th.createdAt(),
		UpdatedAt:              th.updatedAt(),
	}
	if settled != nil {
		thread.SettledOverride = t3.Ptr("settled")
		thread.SettledAt = settled
	}
	if th.VisitedAt != "" {
		thread.LastVisitedAt = t3.Ptr(th.VisitedAt)
	}
	if th.Pinned {
		// Conductor does not say when a workspace was pinned; T3 only needs a time to know a
		// thread is pinned, and orders unordered pins by creation.
		thread.PinnedAt = t3.Ptr(th.Workspace.CreatedAt)
		if th.PinOrderKey != "" {
			thread.PinOrderKey = t3.Ptr(th.PinOrderKey)
		}
	}
	return thread
}

func providerThreadID(threadID string) string  { return "pt:" + threadID }
func providerSessionID(threadID string) string { return "ps:" + threadID }

// Runs are named by their prompt, so a run keeps its id from send to transcript.
func runID(threadID, messageID string) string { return "run:" + threadID + ":" + messageID }

func messageIDOfRun(threadID, runID string) string {
	id, _ := strings.CutPrefix(runID, "run:"+threadID+":")
	return id
}

// run is one turn: a prompt and what the agent did with it.
type run struct {
	ordinal int
	user    transcript.UserMessage
	entries []transcript.Entry
	ended   *transcript.Ended
	status  string
	pending bool
	queued  bool
}

// runsOf reads the transcript and the messages still on their way into runs. Output before
// the first prompt has no run.
func (th *Thread) runsOf() (preamble []transcript.Entry, runs []run) {
	turns := th.parsed().turns
	seen := map[string]bool{}
	for _, turn := range turns {
		if turn.User == nil {
			preamble = append(preamble, turn.Entries...)
			continue
		}
		user := *turn.User
		if t3ID, ok := th.Aliases[user.MessageID]; ok {
			user.MessageID = t3ID
		}
		// Run and item ids come from the prompt's id, so a repeated id gets a suffix; clients
		// key the timeline by them.
		if seen[user.MessageID] {
			user.MessageID = fmt.Sprintf("%s~%d", user.MessageID, len(runs)+1)
		}
		seen[user.MessageID] = true
		seen[turn.User.MessageID] = true
		runs = append(runs, run{ordinal: len(runs) + 1, user: user, entries: turn.Entries, ended: turn.Ended})
	}
	for _, p := range th.Pending {
		if seen[p.MessageID] {
			continue
		}
		runs = append(runs, run{ordinal: len(runs) + 1, user: transcript.UserMessage{MessageID: p.MessageID, Text: p.Text, At: p.At, Attachments: p.Attachments}, pending: true, queued: p.Queued})
	}
	// The latest run is the last one Conductor was given; queued runs wait behind it.
	latest := -1
	for i, r := range runs {
		if !r.queued {
			latest = i
		}
	}
	for i := range runs {
		runs[i].status = th.runStatus(runs[i], i == latest)
	}
	return preamble, runs
}

func (th *Thread) runStatus(r run, latest bool) string {
	switch {
	case r.queued:
		return "queued"
	case r.ended != nil && r.ended.Failure != "":
		return "failed"
	case r.ended != nil:
		return "completed"
	case !latest:
		// A later prompt started, so this turn is over even without an end marker.
		return "completed"
	case hasOpenQuestion(r.entries):
		// The agent asked a question and waits for the answer. Conductor's status API has no
		// word for this, so the transcript says it.
		return "waiting"
	case th.Status == "working":
		return "running"
	case r.pending:
		// Sent, and Conductor has not started the turn yet.
		return "starting"
	case th.Status == "error":
		return "failed"
	case !r.user.Unread && time.Since(parseTime(r.user.At)) < turnStartWindow:
		// Conductor reports a session idle for a moment after a prompt arrives, before the
		// turn starts. A recent prompt with no end is a turn still starting.
		return "starting"
	}
	return "completed"
}

// How long a prompt with no reply yet still counts as starting while Conductor says idle.
const turnStartWindow = 2 * time.Minute

func isActiveRun(status string) bool {
	switch status {
	case "preparing", "queued", "starting", "running", "waiting":
		return true
	}
	return false
}

// Projection is the thread's whole state as T3's thread view reads it.
func (th *Thread) Projection(projectID string) t3.ThreadProjection {
	id := th.Session.ID
	m := th.model
	if m == nil {
		m = initialCatalogue.sessionModel(th.Session.Model)
	}
	sel := m.selection(th.Session)
	thread := th.appThread(projectID, sel)
	ptID := providerThreadID(id)
	preamble, runs := th.runsOf()

	p := t3.ThreadProjection{
		Thread:           thread,
		Runs:             []t3.Run{},
		Attempts:         []any{},
		Nodes:            []t3.Node{},
		Subagents:        []any{},
		ProviderTurns:    []any{},
		RuntimeRequests:  []any{},
		Messages:         []t3.Message{},
		Plans:            []any{},
		TurnItems:        []t3.TurnItem{},
		CheckpointScopes: []any{},
		Checkpoints:      []any{},
		ContextHandoffs:  []any{},
		ContextTransfers: []any{},
		VisibleTurnItems: []t3.ProjectedTurnItem{},
		UpdatedAt:        thread.UpdatedAt,
	}

	for i, e := range preamble {
		addEntry(&p, id, nil, i+1, e, false)
	}
	active := false
	for _, r := range runs {
		rid := runID(id, r.user.MessageID)
		running := isActiveRun(r.status)
		active = active || running
		var completedAt *string
		if r.ended != nil {
			completedAt = t3.Ptr(r.ended.At)
		} else if !running && len(r.entries) > 0 {
			completedAt = t3.Ptr(r.entries[len(r.entries)-1].At)
		}
		var startedAt *string
		if !r.pending || running {
			startedAt = t3.Ptr(r.user.At)
		}
		p.Runs = append(p.Runs, t3.Run{
			ID:                 rid,
			ThreadID:           id,
			Ordinal:            r.ordinal,
			ProviderInstanceID: sel.InstanceID,
			ModelSelection:     sel,
			ProviderThreadID:   t3.Ptr(ptID),
			UserMessageID:      r.user.MessageID,
			Status:             r.status,
			QueueHeld:          r.queued && th.QueueHeld,
			RequestedAt:        r.user.At,
			StartedAt:          startedAt,
			CompletedAt:        completedAt,
		})
		base := r.ordinal * turnOrdinalStride
		text := r.user.Text
		if len(r.user.Attachments) > 0 && text == promptText("", r.user.Attachments) {
			// The gateway wrote this for a message that was only files.
			text = ""
		}
		files := chatAttachments(r.user.Attachments)
		p.Messages = append(p.Messages, t3.Message{
			CreatedBy: "user", CreationSource: "provider", ID: r.user.MessageID, ThreadID: id,
			RunID: t3.Ptr(rid), Role: "user", Text: text, Attachments: files,
			CreatedAt: r.user.At, UpdatedAt: r.user.At,
		})
		p.TurnItems = append(p.TurnItems, t3.TurnItem{
			ID: "user:" + r.user.MessageID, ThreadID: id, RunID: t3.Ptr(rid), Ordinal: base,
			Status: "completed", StartedAt: t3.Ptr(r.user.At), CompletedAt: t3.Ptr(r.user.At), UpdatedAt: r.user.At,
			Type: "user_message", CreatedBy: "user", CreationSource: "provider", MessageID: r.user.MessageID,
			InputIntent: "turn_start", Text: t3.Ptr(text), Attachments: &files,
		})
		for j, e := range r.entries {
			addEntry(&p, id, t3.Ptr(rid), base+j+1, e, running)
		}
		if r.ended != nil && r.ended.Failure != "" {
			p.TurnItems = append(p.TurnItems, t3.TurnItem{
				ID: "failure:" + rid, ThreadID: id, RunID: t3.Ptr(rid), Ordinal: base + turnOrdinalStride - 1,
				Status: "failed", StartedAt: t3.Ptr(r.ended.At), CompletedAt: t3.Ptr(r.ended.At), UpdatedAt: r.ended.At,
				Type: "error", Failure: &t3.Failure{Class: "provider_error", Message: r.ended.Failure},
			})
		}
	}

	status := "ready"
	if active {
		status = "running"
	}
	p.ProviderSessions = []t3.ProviderSession{{
		ID: providerSessionID(id), Driver: m.agent.Driver, ProviderInstanceID: sel.InstanceID,
		Status: status, Cwd: workspacePath(th.Workspace.ID), Model: t3.Ptr(sel.Model),
		Capabilities: providerCapabilities, CreatedAt: thread.CreatedAt, UpdatedAt: thread.UpdatedAt,
	}}
	ptStatus := "idle"
	if active {
		ptStatus = "active"
	}
	pt := t3.ProviderThread{
		ID: ptID, Driver: m.agent.Driver, ProviderInstanceID: sel.InstanceID,
		ProviderSessionID: t3.Ptr(providerSessionID(id)), AppThreadID: t3.Ptr(id),
		NativeThreadRef: &t3.NativeRef{Driver: "conductor", NativeID: id, Strength: "strong"},
		Status:          ptStatus, HandoffIDs: []string{}, CreatedAt: thread.CreatedAt, UpdatedAt: thread.UpdatedAt,
		PendingBackgroundTasks: th.pendingBackground(),
	}
	if len(runs) > 0 {
		pt.FirstRunOrdinal = t3.Ptr(1)
		pt.LastRunOrdinal = t3.Ptr(len(runs))
	}
	p.ProviderThreads = []t3.ProviderThread{pt}

	for i, item := range p.TurnItems {
		p.VisibleTurnItems = append(p.VisibleTurnItems, t3.ProjectedTurnItem{
			Position: i, Visibility: "local", SourceThreadID: id, SourceItemID: item.ID, Item: item,
		})
	}
	return p
}

// parsedTranscript is a thread's transcript read into turns, and the messages it was read from.
type parsedTranscript struct {
	reader *transcript.Reader
	// How many of the thread's messages were read, and the ids of the first and last.
	count       int
	first, last string
	turns       []transcript.Turn
	background  []transcript.BackgroundTask
}

// parsed reads each message of the transcript once. Every publish rebuilds each thread's row,
// and a long transcript takes about a second to read whole. Messages only grow, so the new ones
// are read on from where the last read stopped. When they were read whole in place of their end
// instead, the ends held no longer match and the transcript is read again from its start.
func (th *Thread) parsed() *parsedTranscript {
	n := len(th.Messages)
	p := th.parse
	grown := p != nil && n >= p.count && (p.count == 0 || th.Messages[0].ID == p.first && th.Messages[p.count-1].ID == p.last)
	if grown && n == p.count {
		return p
	}
	if !grown || !p.reader.Read(th.Messages[p.count:]) {
		p = &parsedTranscript{reader: &transcript.Reader{}}
		p.reader.Read(th.Messages)
	}
	p.count = n
	p.turns, p.background = p.reader.Turns(), p.reader.Background()
	if n > 0 {
		p.first, p.last = th.Messages[0].ID, th.Messages[n-1].ID
	}
	th.parse = p
	return p
}

// pendingBackground is the work the agent left running, as T3 shows it. Conductor shows a
// session with background work as still working, so every task counts as awaited, which T3
// shows as the thread waiting. A settled thread's agent is stopped.
func (th *Thread) pendingBackground() []t3.BackgroundTask {
	if th.settledAt() != nil {
		return nil
	}
	var out []t3.BackgroundTask
	for _, task := range th.parsed().background {
		t := t3.BackgroundTask{TaskID: task.ID, Kind: task.Kind, Awaited: t3.Ptr(true)}
		if task.Description != "" {
			t.Description = t3.Ptr(task.Description)
		}
		out = append(out, t)
	}
	return out
}
