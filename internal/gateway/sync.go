package gateway

import (
	"context"
	"errors"
	"sort"
	"sync"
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
	// A thread open in a client is polled this often while its agent works, so replies show
	// soon after Conductor records them. Other threads wait for the next fastInterval.
	openInterval = time.Second
	// Archived workspaces are listed only this far back: long enough to reopen a thread settled
	// recently, short of the thousands an automated agent leaves behind.
	archivedWindow = 2 * 24 * time.Hour
	// How many workspaces' sessions a sweep reads at once.
	sweepConcurrency = 6
	// A workspace active this recently may have a session working, or waiting on work its agent
	// left running, so its sessions' statuses and the ends of their transcripts are read.
	recentWindow = 6 * time.Hour
	// Every this many sweeps, week-old uploads nobody sent are dropped.
	pruneEvery = 10
)

// Run polls Conductor until ctx ends. Sweeps and fast polls run on loops of their own, so a
// long sweep never holds up the replies of a running turn. A rate limit pauses both.
func (h *Hub) Run(ctx context.Context) {
	if h.api.BaseURL == conductor.DefaultBaseURL {
		go h.refreshModels(ctx)
	}
	go h.sweepLoop(ctx)
	h.fastLoop(ctx)
}

func (h *Hub) sweepLoop(ctx context.Context) {
	sweeps := 0
	for {
		delay := sweepInterval
		if h.waitForBackoff(ctx) {
			err := h.sweep(ctx)
			h.recordOutcome("sweep", err)
			h.sweptOnce.Do(func() { close(h.swept) })
			h.mu.Lock()
			resweep := h.resweep
			h.resweep = false
			h.mu.Unlock()
			switch {
			case err != nil:
				delay = 0 // waitForBackoff spaces the retry
			case resweep:
				delay = fastInterval
			default:
				sweeps++
				if sweeps%pruneEvery == 0 {
					h.pruneUploads()
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// fastLoop polls the threads open and working every openInterval, and every thread in use
// every fastInterval or when poked.
func (h *Hub) fastLoop(ctx context.Context) {
	ticker := time.NewTicker(openInterval)
	defer ticker.Stop()
	var polledAll time.Time
	all := true
	for {
		if all {
			polledAll = time.Now()
		}
		if h.waitForBackoff(ctx) {
			h.recordOutcome("poll", h.fastPoll(ctx, all))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			all = time.Since(polledAll) >= fastInterval
		case <-h.wake:
			all = true
		}
	}
}

// waitForBackoff waits out a backoff Conductor asked for; false when ctx ended first.
func (h *Hub) waitForBackoff(ctx context.Context) bool {
	h.mu.Lock()
	until := h.backoffUntil
	h.mu.Unlock()
	if wait := until.Sub(h.now()); wait > 0 {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
	}
	return ctx.Err() == nil
}

// recordOutcome shows a poll loop's Conductor failure as the providers' status, and holds both
// loops back for as long as the failure calls for.
func (h *Hub) recordOutcome(loop string, err error) {
	problem := ""
	wait := time.Duration(0)
	var apiErr *conductor.APIError
	switch {
	case err == nil:
	case errors.Is(err, context.Canceled):
		return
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
	defer h.mu.Unlock()
	if h.problems[loop] != problem {
		shown := h.problemLocked()
		h.problems[loop] = problem
		if h.problemLocked() != shown {
			h.configChanged()
		}
	}
	if until := h.now().Add(wait); until.After(h.backoffUntil) {
		h.backoffUntil = until
	}
}

// problemLocked is the failure shown as the providers' status; empty when Conductor is healthy.
func (h *Hub) problemLocked() string {
	return firstNonEmpty(h.problems["sweep"], h.problems["poll"])
}

// me is the id of the member the API key belongs to. An account sees every workspace in its
// organisation, teammates' included; the sweep lists only the member's own.
func (h *Hub) me(ctx context.Context) (string, error) {
	h.mu.Lock()
	userID := h.userID
	h.mu.Unlock()
	if userID != "" {
		return userID, nil
	}
	me, err := h.api.Me(ctx)
	if err != nil {
		return "", err
	}
	h.mu.Lock()
	h.userID = me.UserID
	h.mu.Unlock()
	return me.UserID, nil
}

// sweep reads recent workspaces and the sessions of those that moved. Lists read before a
// change T3 made (a settle, rename or launch) are stale, so they are dropped and the sweep runs
// again on the next tick.
func (h *Hub) sweep(ctx context.Context) error {
	h.mu.Lock()
	gen := h.localGen
	h.mu.Unlock()
	userID, err := h.me(ctx)
	if err != nil {
		return err
	}
	projects, err := h.api.ListProjects(ctx)
	if err != nil {
		return err
	}
	sections, err := h.api.ListSections(ctx)
	if err != nil {
		return err
	}
	workspaces, err := h.api.ListWorkspaces(ctx, conductor.WorkspaceQuery{Creator: userID})
	if err != nil {
		return err
	}
	// Recently archived workspaces too: their sessions show as settled, and can be unsettled.
	archived, err := h.api.ListWorkspaces(ctx, conductor.WorkspaceQuery{Since: h.now().Add(-archivedWindow), IncludeArchived: true, Creator: userID})
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, w := range workspaces {
		seen[w.ID] = true
	}
	for _, w := range archived {
		if !seen[w.ID] {
			workspaces = append(workspaces, w)
		}
	}
	if err := h.placeWorkspaces(ctx, projects, workspaces); err != nil {
		return err
	}

	h.mu.Lock()
	if h.localGen != gen {
		h.resweep = true
		h.mu.Unlock()
		return nil
	}
	h.projects = map[string]conductor.Project{}
	for _, p := range projects {
		h.projects[p.ID] = p
	}
	h.sections = map[string]conductor.Section{}
	h.pinnedSection = conductor.Section{}
	for _, s := range sections {
		if s.Kind == pinnedKind {
			h.pinnedSection = s
		}
		for _, id := range s.WorkspaceIDs {
			h.sections[id] = s
		}
	}
	listed := map[string]bool{}
	var moved []conductor.Workspace
	for _, w := range workspaces {
		if w.State == "deleted" {
			continue
		}
		listed[w.ID] = true
		// A workspace a hide rule hides whole needs no session list: none of its threads
		// would show.
		hidden := h.cfg.HiddenWorkspace(h.placeLocked(w))
		// A moved workspace is recorded only once its sessions are read, so a sweep that
		// fails part-way reads the rest next time.
		old, ok := h.workspaces[w.ID]
		switch {
		case hidden:
			h.workspaces[w.ID] = w
			h.removeWorkspaceThreadsLocked(w.ID)
			h.hiddenWorkspaces[w.ID] = true
		case !ok || h.refetch[w.ID] || h.hiddenWorkspaces[w.ID] || old.LastActivityAt != w.LastActivityAt || old.State != w.State || old.Name != w.Name:
			delete(h.hiddenWorkspaces, w.ID)
			moved = append(moved, w)
		default:
			h.workspaces[w.ID] = w
		}
	}
	for id := range h.workspaces {
		if !listed[id] {
			delete(h.workspaces, id)
			delete(h.refetch, id)
			delete(h.hiddenWorkspaces, id)
			h.removeWorkspaceThreadsLocked(id)
		}
	}
	h.publishLocked()
	h.mu.Unlock()

	return h.readSessions(ctx, moved)
}

// placeWorkspaces fills in each workspace's project, which Conductor's workspace list leaves
// out. A workspace belongs to the project with its repository; when several projects share
// one, or none has it, the workspace is read on its own, once, since its project never changes.
func (h *Hub) placeWorkspaces(ctx context.Context, projects []conductor.Project, workspaces []conductor.Workspace) error {
	byRepository := map[string][]string{}
	for _, p := range projects {
		if key := repositoryKey(p.GitRemote); key != "" {
			byRepository[key] = append(byRepository[key], p.ID)
		}
	}
	for i := range workspaces {
		w := &workspaces[i]
		if w.ProjectID != "" {
			continue
		}
		if ids := byRepository[repositoryKey(w.RepoURL)]; len(ids) == 1 {
			w.ProjectID = ids[0]
			continue
		}
		h.mu.Lock()
		w.ProjectID = h.workspaceProjects[w.ID]
		h.mu.Unlock()
		if w.ProjectID != "" {
			continue
		}
		full, err := h.api.GetWorkspace(ctx, w.ID)
		if err != nil {
			if threadOnly(err) {
				continue
			}
			return err
		}
		w.ProjectID = full.ProjectID
		h.mu.Lock()
		h.workspaceProjects[w.ID] = full.ProjectID
		h.mu.Unlock()
	}
	return nil
}

// readSessions reads the session lists of moved workspaces, a few at a time. The first error
// stops the rest, which the next sweep reads since their workspaces stay unrecorded.
func (h *Hub) readSessions(ctx context.Context, moved []conductor.Workspace) error {
	return inParallel(ctx, moved, sweepConcurrency, h.readWorkspaceSessions)
}

// inParallel runs do for each item, n at a time. The first error stops the rest and is returned.
func inParallel[T any](ctx context.Context, items []T, n int, do func(context.Context, T) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	work := make(chan T)
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for range min(n, len(items)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range work {
				if err := do(ctx, item); err != nil {
					errs <- err
					cancel()
					return
				}
			}
		}()
	}
feed:
	for _, item := range items {
		select {
		case work <- item:
		case <-ctx.Done():
			break feed
		}
	}
	close(work)
	wg.Wait()
	close(errs)
	return <-errs
}

func (h *Hub) readWorkspaceSessions(ctx context.Context, w conductor.Workspace) error {
	h.mu.Lock()
	gen := h.localGen
	h.mu.Unlock()
	sessions, err := h.api.ListWorkspaceSessions(ctx, w.ID)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.localGen != gen {
		h.refetch[w.ID] = true
		h.resweep = true
		return nil
	}
	h.applySessionsLocked(w, sessions)
	h.workspaces[w.ID] = w
	delete(h.refetch, w.ID)
	h.publishLocked()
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
	recent := w.LastActivityAt != "" && h.now().Sub(parseTime(w.LastActivityAt)) < recentWindow && w.State != "archived"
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
		if (recent && s.ArchivedAt == "") || th.Messages != nil {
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

// How many threads a fast poll reads at once, so a long transcript read holds up no other.
const pollConcurrency = 4

// fastPoll reads the threads in use, or with all false only those open in a client and busy.
// Status says whether a turn runs; new messages are read while it does, and once more when it
// stops.
func (h *Hub) fastPoll(ctx context.Context, all bool) error {
	h.mu.Lock()
	var ids []string
	for id, th := range h.threads {
		if !h.visibleLocked(th) {
			continue
		}
		if !all && (h.open[id] == nil || !th.busy()) {
			continue
		}
		// busy covers a turn Conductor has not started yet, while it still reports idle. An agent
		// waiting on background work may start a turn of its own at any moment.
		if h.dirty[id] || len(th.Pending) > 0 || th.busy() || len(th.pendingBackground()) > 0 {
			ids = append(ids, id)
		}
	}
	h.mu.Unlock()
	return inParallel(ctx, ids, pollConcurrency, h.pollThread)
}

// pollThread reads one thread's status, and its new messages when it may have some.
func (h *Hub) pollThread(ctx context.Context, id string) error {
	readFailed := func(err error) error {
		if err == nil || !threadOnly(err) {
			return err
		}
		h.log.Warn("could not read a transcript", "thread", id, "error", err)
		return nil
	}
	// A loaded thread open in a client has its new messages read every poll, so they are read
	// alongside its status rather than after it.
	h.mu.Lock()
	th, ok := h.threads[id]
	alongside := ok && h.open[id] != nil && th.Messages != nil
	h.mu.Unlock()
	var readAlongside chan error
	if alongside {
		readAlongside = make(chan error, 1)
		go func() { readAlongside <- h.readNewMessages(ctx, id) }()
	}
	status, err := h.api.GetSessionStatus(ctx, id)
	if alongside {
		if err := readFailed(<-readAlongside); err != nil {
			return err
		}
	}
	if err != nil {
		if threadOnly(err) {
			h.log.Warn("could not read a session's status", "thread", id, "error", err)
			return nil
		}
		return err
	}
	h.mu.Lock()
	th, ok = h.threads[id]
	if !ok {
		h.mu.Unlock()
		return nil
	}
	changed := th.Status != status.Status
	// A busy thread is read even when Conductor still says idle: a quick turn can start and
	// finish between two polls. A transcript no client has opened is read whole only when a
	// message T3 sent waits to be found in it, since it can run to thousands of messages;
	// otherwise its end is enough for the sidebar.
	loaded := th.Messages != nil
	pending := len(th.Pending) > 0
	// A dirty thread's workspace moved, which a whole turn can do between two polls.
	read := !loaded || pending || h.dirty[id] || changed || status.Status == "working" || h.open[id] != nil || th.busy()
	// Messages read alongside a status that changed may come from before the change: a turn's
	// last messages land just before Conductor calls the session idle.
	if alongside && !changed {
		read = false
	}
	th.Status = status.Status
	th.StatusError = firstNonEmpty(status.ErrorMessage, status.LastError)
	delete(h.dirty, id)
	h.publishLocked()
	h.mu.Unlock()
	if read {
		readMessages := h.readNewMessages
		switch {
		case !loaded && pending:
			readMessages = h.readWholeTranscript
		case !loaded:
			readMessages = h.readLatestMessages
		}
		if err := readFailed(readMessages(ctx, id)); err != nil {
			return err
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
	return nil
}

// A first transcript read may take a while for a long session; this bounds it.
const transcriptLoadTimeout = 3 * time.Minute

// transcriptLoad is a first read of a thread's transcript under way.
type transcriptLoad struct {
	done chan struct{}
	err  error
}

// loadTranscript reads a thread's whole transcript the first time a client opens it, and says
// why it could not in the client's terms.
func (h *Hub) loadTranscript(ctx context.Context, id string) error {
	if !h.knownThread(ctx, id) {
		return threadNotFound(id)
	}
	if err := h.readWholeTranscript(ctx, id); err != nil {
		var apiErr *conductor.APIError
		if errors.As(err, &apiErr) {
			return failure("OrchestrationV2GetThreadProjectionError", map[string]any{"threadId": id, "message": apiErr.Message})
		}
		return err
	}
	return nil
}

// readWholeTranscript reads a thread's transcript the first time anything needs it. Callers
// that need it meanwhile wait for the same read, and a caller that gives up does not stop it,
// so a long transcript is read once even while clients retry.
func (h *Hub) readWholeTranscript(ctx context.Context, id string) error {
	h.mu.Lock()
	th, ok := h.threads[id]
	if !ok || (th.Messages != nil && !th.Partial) {
		h.mu.Unlock()
		return nil
	}
	load := h.loading[id]
	if load == nil {
		load = &transcriptLoad{done: make(chan struct{})}
		h.loading[id] = load
		go func() {
			readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), transcriptLoadTimeout)
			defer cancel()
			load.err = h.readMessages(readCtx, id, true)
			h.mu.Lock()
			delete(h.loading, id)
			h.mu.Unlock()
			close(load.done)
		}()
	}
	h.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-load.done:
	}
	if load.err != nil {
		return load.err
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
	return h.readMessages(ctx, id, false)
}

// readLatestMessages reads the end of a transcript no client has opened, for the sidebar: the
// latest turn and what the agent left running.
func (h *Hub) readLatestMessages(ctx context.Context, id string) error {
	messages, err := h.api.ListLatestMessages(ctx, id)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	th, ok := h.threads[id]
	if !ok || th.Messages != nil {
		return nil
	}
	th.Messages = append([]conductor.Message{}, messages...)
	th.Partial = true
	h.noteRemoteFilesLocked(id, messages)
	h.publishLocked()
	return nil
}

// readMessages reads the messages after the last one held or, with whole, the transcript from
// its start, which a thread holding only its transcript's end needs when a client opens it.
func (h *Hub) readMessages(ctx context.Context, id string, whole bool) error {
	h.mu.Lock()
	th, ok := h.threads[id]
	after := ""
	if ok && !whole && len(th.Messages) > 0 {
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
	h.noteRemoteFilesLocked(id, messages)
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
	if whole {
		// The end held already comes before the rest read now; later reads go on from the last.
		sort.SliceStable(th.Messages, func(a, b int) bool { return th.Messages[a].SessionIndex < th.Messages[b].SessionIndex })
		th.Partial = false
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
	for _, turn := range th.parsed().turns {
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
			if prompt.MessageID == p.MessageID || (prompt.Text == promptText(p.Text, p.Attachments) && !parseTime(prompt.At).Before(sent)) {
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
	err := h.sweep(ctx)
	h.sweptOnce.Do(func() { close(h.swept) })
	if err != nil {
		return err
	}
	return h.fastPoll(ctx, true)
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

// knownThread says whether a thread shows. Right after a start it waits for the first sweep
// before saying no: clients that reconnect after a restart act on threads the gateway is
// still reading.
func (h *Hub) knownThread(ctx context.Context, id string) bool {
	h.mu.Lock()
	_, ok := h.visibleThreadLocked(id)
	h.mu.Unlock()
	if ok {
		return true
	}
	select {
	case <-h.swept:
	case <-ctx.Done():
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok = h.visibleThreadLocked(id)
	return ok
}
