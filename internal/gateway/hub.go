package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/config"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

// Hub holds what the gateway knows of Conductor and fans changes out to T3 clients.
//
// Every change goes through publishLocked, which rebuilds the shell rows and the projections
// of open threads, compares them with what it last sent, and sends whole-entity updates for
// what changed. Anything removed is sent as a fresh snapshot, which clients treat as a reset.
type Hub struct {
	cfg   config.Config
	api   *conductor.Client
	store *Store
	log   *slog.Logger
	now   func() time.Time
	// Wakes the poller, for a send or an open thread that needs reading now.
	wake chan struct{}
	// Called with the lock held when the providers' status changes.
	configChanged func()
	// Lists a remote's branches; tests replace it.
	lsRemote func(ctx context.Context, remote string) ([]string, string, error)
	// How often a workspace being prepared is checked on; tests shorten it.
	setupInterval time.Duration
	// Where uploads wait until their message goes to Conductor, and the key that signs upload
	// and download links. See attachments.go.
	uploadsDir string
	urlKey     []byte
	// Files Conductor holds, by the id T3 knows them by.
	remoteFiles map[string]remoteFile
	// First transcript reads under way, by thread.
	loading map[string]*transcriptLoad
	// Projects of workspaces that had to be read alone to learn them; see placeWorkspaces.
	workspaceProjects map[string]string
	// The Conductor member the API key belongs to, read once. Only their workspaces show.
	userID string
	// Closed once the first sweep after a start has ended; see knownThread.
	swept     chan struct{}
	sweptOnce sync.Once

	mu        sync.Mutex
	catalogue *modelCatalogue
	projects  map[string]conductor.Project
	sections  map[string]conductor.Section // by workspace id; a workspace is in one at most
	// Conductor's Pinned section, which T3's pins file workspaces in. Its workspace list is
	// not kept up to date: sections is.
	pinnedSection conductor.Section
	workspaces    map[string]conductor.Workspace
	threads       map[string]*Thread
	// Threads whose status must be read on the next fast poll.
	dirty map[string]bool
	// The last Conductor failure of each poll loop ("sweep", "poll"), shown as the providers'
	// status. Each loop keeps its own, so one loop's success never hides the other's failure.
	problems map[string]string
	// Counts changes T3 makes in Conductor, so a sweep can tell its lists are older.
	localGen int
	// Workspaces whose sessions a sweep read too early, and so must read again.
	refetch map[string]bool
	resweep bool
	// Workspaces a hide rule hides whole, whose sessions are never read.
	hiddenWorkspaces map[string]bool
	// No poll calls Conductor before this, after it asked the gateway to slow down.
	backoffUntil time.Time

	// One sequence for the shell and every thread stream: clients compare a command's result
	// with either.
	seq           int
	shellRows     map[string]published[t3.ThreadShell]
	shellProjects map[string]published[t3.Project]
	shellSubs     map[*subscriber]struct{}
	open          map[string]*openThread
	refs          map[string]remoteRefs
}

type published[T any] struct {
	value T
	json  []byte
}

func publish[T any](v T) published[T] {
	raw, _ := json.Marshal(v)
	return published[T]{value: v, json: raw}
}

type openThread struct {
	last map[string][]byte // entity key → encoded entity
	subs map[*subscriber]struct{}
}

// subscriber queues what a stream has yet to send. A queue that grows past its cap is dropped
// for a fresh snapshot, so a slow client never holds the hub up.
type subscriber struct {
	mu     sync.Mutex
	queue  []any
	resync bool
	notify chan struct{}
}

const subscriberQueueCap = 2000

func newSubscriber() *subscriber { return &subscriber{notify: make(chan struct{}, 1)} }

func (s *subscriber) push(items ...any) {
	s.mu.Lock()
	if !s.resync {
		s.queue = append(s.queue, items...)
		if len(s.queue) > subscriberQueueCap {
			s.queue, s.resync = nil, true
		}
	}
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *subscriber) take() (items []any, resync bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	items, resync = s.queue, s.resync
	s.queue, s.resync = nil, false
	return items, resync
}

func NewHub(cfg config.Config, api *conductor.Client, store *Store, log *slog.Logger) *Hub {
	return &Hub{
		cfg: cfg, api: api, store: store, log: log, now: time.Now,
		catalogue:         initialCatalogue,
		wake:              make(chan struct{}, 1),
		swept:             make(chan struct{}),
		configChanged:     func() {},
		lsRemote:          lsRemote,
		setupInterval:     fastInterval,
		uploadsDir:        filepath.Join(filepath.Dir(store.path), "uploads"),
		urlKey:            newURLKey(),
		remoteFiles:       map[string]remoteFile{},
		loading:           map[string]*transcriptLoad{},
		workspaceProjects: map[string]string{},
		refs:              map[string]remoteRefs{},
		projects:          map[string]conductor.Project{},
		sections:          map[string]conductor.Section{},
		workspaces:        map[string]conductor.Workspace{},
		threads:           map[string]*Thread{},
		dirty:             map[string]bool{},
		refetch:           map[string]bool{},
		problems:          map[string]string{},
		hiddenWorkspaces:  map[string]bool{},
		shellRows:         map[string]published[t3.ThreadShell]{},
		shellProjects:     map[string]published[t3.Project]{},
		shellSubs:         map[*subscriber]struct{}{},
		open:              map[string]*openThread{},
	}
}

func (h *Hub) nowString() string { return h.now().UTC().Format("2006-01-02T15:04:05.000Z") }

func (h *Hub) poke() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

// visibleLocked is a thread T3 may see: its project is known and no hide rule matches it.
func (h *Hub) visibleLocked(th *Thread) bool {
	if _, ok := h.projects[th.Workspace.ProjectID]; !ok {
		return false
	}
	place := h.placeLocked(th.Workspace)
	place.Title = th.title()
	return !h.cfg.Hidden(place)
}

// placeLocked is where a workspace sits, as hide rules see it: in one of the account's own
// sections, pinned, or neither. A section without a kind counts as the account's own, since
// Conductor's API may leave the kind out.
func (h *Hub) placeLocked(w conductor.Workspace) config.Session {
	place := config.Session{Workspace: w.Name}
	switch s := h.sections[w.ID]; s.Kind {
	case pinnedKind:
		place.Pinned = true
	case "custom", "":
		place.Section = s.Name
	}
	return place
}

func (h *Hub) visibleThreadLocked(id string) (*Thread, bool) {
	th, ok := h.threads[id]
	if !ok || !h.visibleLocked(th) {
		return nil, false
	}
	return th, true
}

func (h *Hub) shellSnapshotLocked() t3.ShellSnapshot {
	snap := t3.ShellSnapshot{
		SchemaVersion:    2,
		SnapshotSequence: h.seq,
		Projects:         []t3.Project{},
		Threads:          []t3.ThreadShell{},
		ArchivedThreads:  []t3.ThreadShell{},
	}
	for _, p := range h.shellProjects {
		snap.Projects = append(snap.Projects, p.value)
	}
	for _, row := range h.shellRows {
		snap.Threads = append(snap.Threads, row.value)
	}
	sort.Slice(snap.Projects, func(a, b int) bool { return snap.Projects[a].ID < snap.Projects[b].ID })
	sort.Slice(snap.Threads, func(a, b int) bool { return snap.Threads[a].ID < snap.Threads[b].ID })
	return snap
}

// publishLocked sends every subscriber what changed since the last call.
func (h *Hub) publishLocked() {
	visits := h.store.Visits()
	pinOrder := h.store.PinOrder()
	var events []any
	reset := false

	projects := map[string]published[t3.Project]{}
	for id, p := range h.projects {
		projects[id] = publish(projectOf(p, epoch, h.catalogue.defaultSelection))
	}
	for id, p := range projects {
		if old, ok := h.shellProjects[id]; !ok || !bytes.Equal(old.json, p.json) {
			h.seq++
			events = append(events, map[string]any{"kind": "project.updated", "sequence": h.seq, "project": p.value})
		}
	}
	for id := range h.shellProjects {
		if _, ok := projects[id]; !ok {
			reset = true
		}
	}
	h.shellProjects = projects

	rows := map[string]published[t3.ThreadShell]{}
	for id, th := range h.threads {
		if !h.visibleLocked(th) {
			continue
		}
		th.model = h.catalogue.sessionModel(th.Session.Model)
		th.VisitedAt = visits[id]
		th.Pinned = h.sections[th.Workspace.ID].Kind == pinnedKind
		th.PinOrderKey = pinOrder[id]
		rows[id] = publish(th.Shell(th.Workspace.ProjectID))
	}
	for id, row := range rows {
		if old, ok := h.shellRows[id]; !ok || !bytes.Equal(old.json, row.json) {
			h.seq++
			events = append(events, map[string]any{"kind": "thread.updated", "sequence": h.seq, "location": "active", "thread": row.value})
		}
	}
	for id := range h.shellRows {
		if _, ok := rows[id]; !ok {
			h.seq++
			events = append(events, map[string]any{"kind": "thread.removed", "sequence": h.seq, "location": "active", "threadId": id})
		}
	}
	h.shellRows = rows

	if reset {
		h.seq++
		snapshot := h.shellSnapshotItemLocked()
		for sub := range h.shellSubs {
			sub.push(snapshot)
		}
	} else if len(events) > 0 {
		for sub := range h.shellSubs {
			sub.push(events...)
		}
	}

	for id, ot := range h.open {
		h.publishThreadLocked(id, ot)
	}
}

func (h *Hub) shellSnapshotItemLocked() map[string]any {
	return map[string]any{"kind": "snapshot", "snapshot": h.shellSnapshotLocked()}
}

// entitiesOf keys every entity of a projection, in the order events about them must go out:
// the thread, then runs, then what belongs to runs.
func entitiesOf(p t3.ThreadProjection) (keys []string, values map[string]any, types map[string]string) {
	values, types = map[string]any{}, map[string]string{}
	add := func(eventType, key string, v any) {
		keys = append(keys, key)
		values[key], types[key] = v, eventType
	}
	add("thread.metadata-updated", "thread", p.Thread)
	for _, s := range p.ProviderSessions {
		add("provider-session.updated", "provider-session:"+s.ID, s)
	}
	for _, pt := range p.ProviderThreads {
		add("provider-thread.updated", "provider-thread:"+pt.ID, pt)
	}
	for _, r := range p.Runs {
		add("run.updated", "run:"+r.ID, r)
	}
	for _, m := range p.Messages {
		add("message.updated", "message:"+m.ID, m)
	}
	for _, item := range p.TurnItems {
		add("turn-item.updated", "item:"+item.ID, item)
	}
	return keys, values, types
}

func (h *Hub) threadSnapshotLocked(id string, ot *openThread) (map[string]any, bool) {
	th, ok := h.visibleThreadLocked(id)
	if !ok {
		return nil, false
	}
	return map[string]any{"kind": "snapshot", "snapshotSequence": h.seq, "projection": th.Projection(th.Workspace.ProjectID)}, true
}

func (h *Hub) publishThreadLocked(id string, ot *openThread) {
	th, ok := h.visibleThreadLocked(id)
	if !ok {
		// Hidden or gone: the stream ends; the shell already removed the row.
		for sub := range ot.subs {
			sub.push(nil)
		}
		return
	}
	projection := th.Projection(th.Workspace.ProjectID)
	keys, values, types := entitiesOf(projection)
	next := make(map[string][]byte, len(keys))
	var events []any
	for _, key := range keys {
		raw, _ := json.Marshal(values[key])
		next[key] = raw
		if old, ok := ot.last[key]; ok && bytes.Equal(old, raw) {
			continue
		}
		h.seq++
		events = append(events, map[string]any{
			"kind":     "event",
			"sequence": h.seq,
			"event": t3.DomainEvent{
				ID: id + ":" + itoaSeq(h.seq), ThreadID: id, OccurredAt: projection.UpdatedAt,
				Type: types[key], Payload: values[key],
			},
		})
	}
	removed := false
	for key := range ot.last {
		if _, ok := next[key]; !ok {
			removed = true
		}
	}
	ot.last = next
	if removed {
		h.seq++
		snapshot, _ := h.threadSnapshotLocked(id, ot)
		for sub := range ot.subs {
			sub.push(snapshot)
		}
		return
	}
	if len(events) > 0 {
		for sub := range ot.subs {
			sub.push(events...)
		}
	}
}

func itoaSeq(n int) string {
	raw, _ := json.Marshal(n)
	return string(raw)
}

// streamShell runs one shell subscription.
func (h *Hub) streamShell(ctx context.Context, marker bool, emit func(...any) error) error {
	sub := newSubscriber()
	h.mu.Lock()
	h.shellSubs[sub] = struct{}{}
	snapshot := h.shellSnapshotItemLocked()
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.shellSubs, sub)
		h.mu.Unlock()
	}()
	first := []any{snapshot}
	if marker {
		first = append(first, map[string]string{"kind": "synchronized"})
	}
	if err := emit(first...); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-sub.notify:
		}
		items, resync := sub.take()
		if resync {
			h.mu.Lock()
			h.seq++
			items = []any{h.shellSnapshotItemLocked()}
			h.mu.Unlock()
		}
		if err := emit(items...); err != nil {
			return err
		}
	}
}

// errThreadGone ends a thread stream whose thread left the gateway's view.
var errThreadGone = &threadGone{}

type threadGone struct{}

func (*threadGone) Error() string { return "thread is no longer visible" }

// streamThread runs one thread subscription. The transcript is read before the snapshot, so
// a client opening a thread sees its history at once.
func (h *Hub) streamThread(ctx context.Context, id string, marker bool, emit func(...any) error) error {
	if err := h.loadTranscript(ctx, id); err != nil {
		return err
	}
	sub := newSubscriber()
	h.mu.Lock()
	ot := h.open[id]
	if ot == nil {
		ot = &openThread{subs: map[*subscriber]struct{}{}}
		h.open[id] = ot
		h.publishThreadLocked(id, ot)
	}
	ot.subs[sub] = struct{}{}
	snapshot, ok := h.threadSnapshotLocked(id, ot)
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(ot.subs, sub)
		if len(ot.subs) == 0 {
			delete(h.open, id)
		}
		h.mu.Unlock()
	}()
	if !ok {
		return threadNotFound(id)
	}
	first := []any{snapshot}
	if marker {
		first = append(first, map[string]string{"kind": "synchronized"})
	}
	if err := emit(first...); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-sub.notify:
		}
		items, resync := sub.take()
		if resync {
			h.mu.Lock()
			h.seq++
			snapshot, ok := h.threadSnapshotLocked(id, ot)
			h.mu.Unlock()
			if !ok {
				return nil
			}
			items = []any{snapshot}
		}
		for i, item := range items {
			if item == nil {
				// The thread left the gateway's view.
				if err := emit(items[:i]...); err != nil {
					return err
				}
				return nil
			}
		}
		if err := emit(items...); err != nil {
			return err
		}
	}
}

func threadNotFound(id string) error {
	return failure("OrchestrationV2GetThreadProjectionError", map[string]any{
		"threadId": id,
		"message":  "This Conductor session is not available. It may be hidden by your config, or gone from Conductor.",
	})
}
