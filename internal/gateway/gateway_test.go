package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/isaacharrisholt/t3code-conductor/contracts/conformance"
	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/config"
	"github.com/isaacharrisholt/t3code-conductor/internal/fakeconductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/transcript"
)

// env is a gateway in front of a fake Conductor, with one paired client.
type env struct {
	t      *testing.T
	fake   *fakeconductor.Fake
	hub    *Hub
	server *Server
	http   *httptest.Server
	token  string
}

// interceptor answers a Conductor request itself when it returns true.
type interceptor func(w http.ResponseWriter, r *http.Request) bool

func newEnv(t *testing.T, hide ...config.HideRule) *env {
	t.Helper()
	return newEnvWith(t, nil, hide...)
}

func newEnvWith(t *testing.T, intercept interceptor, hide ...config.HideRule) *env {
	t.Helper()
	fake := fakeconductor.New()
	fake.AddProject("proj-1", "Widgets", "git@github.com:acme/widgets.git")
	fake.AddWorkspace("ws-1", "proj-1", "fix-login")
	fake.AddSession("sess-1", "ws-1", "Fix login", "Fix the login page")
	fake.AddWorkspace("ws-archie", "proj-1", "archie-nightly")
	fake.AddSession("sess-archie", "ws-archie", "Nightly triage", "Triage issues")
	fake.AddSection("Archie", "ws-archie")
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if intercept == nil || !intercept(w, r) {
			fake.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(api.Close)

	cfg := config.Config{APIKey: "test-key", APIURL: api.URL, Listen: "127.0.0.1:0", Label: "Conductor", Hide: hide}
	store, err := OpenStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	hub := NewHub(cfg, conductor.NewClient(api.URL, "test-key"), store, log)
	hub.setupInterval = 10 * time.Millisecond
	hub.lsRemote = func(context.Context, string) ([]string, string, error) {
		return []string{"feature/login", "main", "release"}, "main", nil
	}
	server := NewServer(hub, cfg.Listen, t.TempDir(), log, nil)
	gw := httptest.NewServer(server.Handler())
	t.Cleanup(gw.Close)
	server.SetBoundAddr(gw.Listener.Addr().String())
	t.Cleanup(server.Connect().Stop)
	e := &env{t: t, fake: fake, hub: hub, server: server, http: gw}
	if intercept == nil {
		e.poll()
	}
	e.token = e.pair()
	return e
}

func (e *env) poll() {
	e.t.Helper()
	if err := e.hub.PollOnce(context.Background()); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) postForm(path string, form url.Values, token string) (*http.Response, map[string]any) {
	e.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, e.http.URL+path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	var body map[string]any
	_ = json.NewDecoder(res.Body).Decode(&body)
	return res, body
}

// pair spends a pairing link's code the way T3 Code's clients do.
func (e *env) pair() string {
	e.t.Helper()
	link := e.server.PairingLink(e.http.URL)
	code := link[strings.Index(link, "#token=")+len("#token="):]
	form := url.Values{
		"grant_type":           {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"subject_token":        {code},
		"subject_token_type":   {bootstrapTokenType},
		"requested_token_type": {accessTokenType},
	}
	res, body := e.postForm("/oauth/token", form, "")
	if res.StatusCode != http.StatusOK {
		e.t.Fatalf("token exchange: %d %v", res.StatusCode, body)
	}
	check(e.t, "http:auth.token:success", body)
	// A code works once.
	if res, _ := e.postForm("/oauth/token", form, ""); res.StatusCode != http.StatusUnauthorized {
		e.t.Fatalf("reused pairing code answered %d", res.StatusCode)
	}
	return body["access_token"].(string)
}

func check(t *testing.T, key string, value any) {
	t.Helper()
	if err := conformance.Check(key, value); err != nil {
		t.Fatalf("does not match T3 Code's contract: %v\nvalue: %s", err, mustJSON(value))
	}
}

func mustJSON(v any) string {
	raw, _ := json.Marshal(v)
	if len(raw) > 4000 {
		return string(raw[:4000]) + "…"
	}
	return string(raw)
}

// client is a T3 Code RPC client on the gateway's socket.
type client struct {
	t      *testing.T
	ws     *websocket.Conn
	nextID int
	// Frames by request id, in arrival order. The reader and the test both reach it.
	mu     sync.Mutex
	frames map[string]chan map[string]any
}

func (e *env) connect() *client {
	e.t.Helper()
	res, body := e.postForm("/api/auth/websocket-ticket", nil, e.token)
	if res.StatusCode != http.StatusOK {
		e.t.Fatalf("ticket: %d %v", res.StatusCode, body)
	}
	check(e.t, "http:auth.webSocketTicket:success", body)
	u := strings.Replace(e.http.URL, "http", "ws", 1) + "/ws?orchestrationProtocol=2&wsTicket=" + body["ticket"].(string)
	// Asks for compression, as browsers do.
	ws, _, err := websocket.Dial(context.Background(), u, &websocket.DialOptions{CompressionMode: websocket.CompressionContextTakeover})
	if err != nil {
		e.t.Fatal(err)
	}
	ws.SetReadLimit(64 << 20)
	c := &client{t: e.t, ws: ws, frames: map[string]chan map[string]any{}}
	e.t.Cleanup(func() { ws.CloseNow() })
	go c.read()
	return c
}

func (c *client) read() {
	for {
		_, data, err := c.ws.Read(context.Background())
		if err != nil {
			return
		}
		var frame map[string]any
		if json.Unmarshal(data, &frame) != nil {
			continue
		}
		if id, ok := frame["requestId"]; ok {
			c.channel(fmt.Sprint(id)) <- frame
		}
	}
}

func (c *client) channel(id string) chan map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Requests register before they are sent, so this never races a reader in practice; a
	// late frame for an unknown id gets its own channel.
	if ch, ok := c.frames[id]; ok {
		return ch
	}
	ch := make(chan map[string]any, 256)
	c.frames[id] = ch
	return ch
}

func (c *client) send(method string, payload any) string {
	c.t.Helper()
	c.nextID++
	id := fmt.Sprint(c.nextID)
	c.channel(id)
	raw, _ := json.Marshal(map[string]any{"_tag": "Request", "id": id, "tag": method, "payload": payload, "headers": []any{}})
	if err := c.ws.Write(context.Background(), websocket.MessageText, raw); err != nil {
		c.t.Fatal(err)
	}
	return id
}

func (c *client) next(id string) map[string]any {
	c.t.Helper()
	select {
	case frame := <-c.channel(id):
		return frame
	case <-time.After(5 * time.Second):
		c.t.Fatalf("no frame for request %s", id)
		return nil
	}
}

// call sends a call and returns its exit, checked against the method's contract.
func (c *client) call(method string, payload any) map[string]any {
	c.t.Helper()
	exit := c.next(c.send(method, payload))["exit"].(map[string]any)
	if exit["_tag"] == "Success" {
		check(c.t, "rpc:"+method+":success", exit["value"])
	} else if cause, ok := exit["cause"].([]any); ok && cause[0].(map[string]any)["_tag"] == "Fail" {
		check(c.t, "rpc:"+method+":error", cause[0].(map[string]any)["error"])
	}
	return exit
}

// stream is a subscription whose values are checked as they arrive.
type stream struct {
	c      *client
	id     string
	method string
	values []any
}

func (c *client) subscribe(method string, payload any) *stream {
	return &stream{c: c, id: c.send(method, payload), method: method}
}

func (s *stream) next() map[string]any {
	s.c.t.Helper()
	return s.nextValue().(map[string]any)
}

// nextValue is the next value of any shape, such as null or a list.
func (s *stream) nextValue() any {
	s.c.t.Helper()
	for len(s.values) == 0 {
		frame := s.c.next(s.id)
		if frame["_tag"] != "Chunk" {
			s.c.t.Fatalf("%s ended: %s", s.method, mustJSON(frame))
		}
		for _, value := range frame["values"].([]any) {
			checkStreamValue(s.c.t, s.method, value)
			s.values = append(s.values, value)
		}
	}
	v := s.values[0]
	s.values = s.values[1:]
	return v
}

// until reads values until one satisfies match.
func (s *stream) until(match func(map[string]any) bool) map[string]any {
	s.c.t.Helper()
	for {
		if v := s.next(); match(v) {
			return v
		}
	}
}

func checkStreamValue(t *testing.T, method string, v any) {
	t.Helper()
	if method != "orchestration.subscribeThread" {
		check(t, "rpc:"+method+":success", v)
		return
	}
	value := v.(map[string]any)
	// Thread stream items are wrapped in a compact-id transform, so their parts are checked.
	switch value["kind"] {
	case "snapshot":
		projection := value["projection"].(map[string]any)
		check(t, "schema:OrchestrationV2ThreadProjection", projection)
		// The projection accepts unknown turn item shapes, so each item is also checked the
		// way an event carrying it would be, which decodes known types in full.
		for _, item := range projection["turnItems"].([]any) {
			check(t, "schema:OrchestrationV2DomainEvent", map[string]any{
				"id": "check", "threadId": projection["thread"].(map[string]any)["id"],
				"occurredAt": projection["updatedAt"], "type": "turn-item.updated", "payload": item,
			})
		}
	case "event":
		check(t, "schema:OrchestrationV2DomainEvent", value["event"])
	}
}

func eventOf(v map[string]any) (string, map[string]any) {
	if v["kind"] != "event" {
		return "", nil
	}
	event := v["event"].(map[string]any)
	payload, _ := event["payload"].(map[string]any)
	return event["type"].(string), payload
}

func itemTypes(projection map[string]any) []string {
	var types []string
	for _, item := range projection["turnItems"].([]any) {
		types = append(types, item.(map[string]any)["type"].(string))
	}
	return types
}

// Behind a proxy such as Tailscale Funnel, the scheme and host a request arrives with are not
// the ones clients use, so the next pairing link must come from the public URL.
func TestPairingLinksUseThePublicURL(t *testing.T) {
	e := newEnv(t)
	e.hub.cfg.PublicURL = "https://acer.example.ts.net:8443"
	var offered string
	e.server.onPaired = func(link string) { offered = link }
	e.pair()
	if !strings.HasPrefix(offered, "https://acer.example.ts.net:8443/pair#token=") {
		t.Fatalf("offered %q", offered)
	}
}

func TestSessionStateAndConfigMatchContracts(t *testing.T) {
	e := newEnv(t)
	req, _ := http.NewRequest(http.MethodGet, e.http.URL+"/api/auth/session", nil)
	req.Header.Set("Authorization", "Bearer "+e.token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var session map[string]any
	_ = json.NewDecoder(res.Body).Decode(&session)
	check(t, "http:auth.session:success", session)
	// Clients refuse to send a settings change, a model favourite included, without settings:write.
	if session["authenticated"] != true || !strings.Contains(mustJSON(session["permissions"]), `"settings:write"`) {
		t.Fatalf("session = %v", session)
	}
	res, err = http.Get(e.http.URL + "/.well-known/t3/environment")
	if err != nil {
		t.Fatal(err)
	}
	var descriptor map[string]any
	_ = json.NewDecoder(res.Body).Decode(&descriptor)
	check(t, "http:metadata.descriptor:success", descriptor)

	c := e.connect()
	config := c.subscribe("subscribeServerConfig", map[string]any{}).next()
	if config["type"] != "snapshot" {
		t.Fatalf("first config item = %v", config["type"])
	}
	// Calls a stock client makes on its own; each answer is checked against the contract.
	for _, method := range []string{"server.getConfig", "server.refreshProviders", "server.reportClientActivity", "orchestration.getArchivedShellSnapshot", "server.discoverSourceControl"} {
		if exit := c.call(method, map[string]any{}); exit["_tag"] != "Success" {
			t.Fatalf("%s = %s", method, mustJSON(exit))
		}
	}
	if exit := c.call("workspace.taskFolder", map[string]any{"worktreePath": "/x"}); exit["_tag"] != "Success" {
		t.Fatalf("taskFolder = %s", mustJSON(exit))
	}
	// A workspace file has nowhere to come from; the refusal is the one T3 declares.
	refused := c.call("assets.createUrl", map[string]any{"resource": map[string]any{"_tag": "workspace-file", "threadId": "sess-1", "path": "README.md"}})
	if cause, _ := refused["cause"].([]any); len(cause) == 0 || cause[0].(map[string]any)["_tag"] != "Fail" {
		t.Fatalf("createUrl = %s", mustJSON(refused))
	}
	if tasks := c.subscribe("scheduledTasks.subscribe", map[string]any{}).next(); mustJSON(tasks["tasks"]) != "[]" {
		t.Fatalf("scheduled tasks = %s", mustJSON(tasks))
	}
	lifecycle := c.subscribe("subscribeServerLifecycle", map[string]any{})
	if v := lifecycle.next(); v["type"] != "welcome" {
		t.Fatalf("lifecycle = %v", v)
	}
}

func TestUnservedMethodsAnswerWithoutBreakingTheSocket(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	// An unserved stream stays open and silent, as a client's durable subscription needs.
	silent := c.send("subscribeTerminalMetadata", map[string]any{})
	// A newer client's subscription that no pinned version has stays silent too.
	future := c.send("future.subscribeSomething", map[string]any{})
	exit := c.call("projects.listDirectory", map[string]any{"cwd": "/"})
	if exit["_tag"] != "Failure" {
		t.Fatalf("unserved call = %v", exit)
	}
	if exit := c.call("server.probe", map[string]any{}); exit["_tag"] != "Success" {
		t.Fatalf("socket broke: %v", exit)
	}
	// Answers to the calls above arrive before the probe's, so silence here is real.
	for _, id := range []string{silent, future} {
		select {
		case frame := <-c.channel(id):
			t.Fatalf("silent stream sent %v", frame)
		default:
		}
	}
}

func TestShellShowsSessionsAndHidesMatchingOnes(t *testing.T) {
	e := newEnv(t, config.HideRule{Section: "*"})
	c := e.connect()
	shell := c.subscribe("orchestration.subscribeShell", map[string]any{"requestCompletionMarker": true})
	snapshot := shell.next()["snapshot"].(map[string]any)
	threads := snapshot["threads"].([]any)
	if len(threads) != 1 || threads[0].(map[string]any)["id"] != "sess-1" {
		t.Fatalf("threads = %s", mustJSON(threads))
	}
	project := snapshot["projects"].([]any)[0].(map[string]any)
	identity := project["repositoryIdentity"].(map[string]any)
	if identity["canonicalKey"] != "github.com/acme/widgets" {
		t.Fatalf("identity = %v", identity)
	}
	if v := shell.next(); v["kind"] != "synchronized" {
		t.Fatalf("after snapshot = %v", v)
	}
	// A hidden thread cannot be opened either.
	exit := c.call("orchestration.getThreadProjection", map[string]any{"threadId": "sess-archie"})
	if exit["_tag"] != "Failure" {
		t.Fatalf("hidden thread opened: %v", exit)
	}
}

func TestSendingAMessageRunsATurn(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	thread := c.subscribe("orchestration.subscribeThread", map[string]any{"threadId": "sess-1"})
	projection := thread.next()["projection"].(map[string]any)
	if got := strings.Join(itemTypes(projection), ","); got != "user_message,reasoning,command_execution,assistant_message" {
		t.Fatalf("history = %s", got)
	}

	send := func(messageID, text string) {
		t.Helper()
		exit := c.call("orchestration.dispatchCommand", map[string]any{
			"type": "message.dispatch", "commandId": "cmd-" + messageID, "threadId": "sess-1", "messageId": messageID,
			"text": text, "attachments": []any{}, "dispatchMode": map[string]any{"type": "queue_after_active"},
			"createdBy": "user", "creationSource": "web", "createdAt": time.Now().UTC().Format(time.RFC3339),
		})
		if exit["_tag"] != "Success" {
			t.Fatalf("dispatch = %s", mustJSON(exit))
		}
	}
	runStatus := func(messageID, status string) func(map[string]any) bool {
		return func(v map[string]any) bool {
			kind, payload := eventOf(v)
			return kind == "run.updated" && payload["userMessageId"] == messageID && payload["status"] == status
		}
	}

	send("msg-1", "Now add a test")
	// The message shows at once, before Conductor's transcript has it.
	thread.until(func(v map[string]any) bool {
		kind, payload := eventOf(v)
		return kind == "turn-item.updated" && payload["messageId"] == "msg-1"
	})
	e.poll()
	// Conductor reports the session idle once more before the turn starts.
	e.poll()
	thread.until(runStatus("msg-1", "running"))

	// Conductor takes one turn at a time, so a message sent meanwhile waits in the gateway.
	send("msg-2", "Then update the docs")
	thread.until(runStatus("msg-2", "queued"))

	e.fake.Finish("sess-1")
	e.poll()
	answered, completed := false, false
	thread.until(func(v map[string]any) bool {
		kind, payload := eventOf(v)
		answered = answered || (kind == "turn-item.updated" && payload["type"] == "assistant_message" && payload["text"] == "Done: Now add a test")
		completed = completed || runStatus("msg-1", "completed")(v)
		return answered && completed
	})
	// The finished turn frees the thread, and the queued message goes.
	thread.until(runStatus("msg-2", "starting"))
	e.poll()
	e.poll()
	thread.until(runStatus("msg-2", "running"))
}

func TestSettlingArchivesTheSessionThenTheWorkspace(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	settle := func(kind string) {
		t.Helper()
		exit := c.call("orchestration.dispatchCommand", map[string]any{
			"type": kind, "commandId": "cmd-" + kind, "threadId": "sess-1", "reason": "user",
			"createdAt": time.Now().UTC().Format(time.RFC3339),
		})
		if exit["_tag"] != "Success" {
			t.Fatalf("%s = %s", kind, mustJSON(exit))
		}
	}
	callsTo := func(suffix string) int {
		n := 0
		for _, call := range e.fake.Calls {
			if strings.HasSuffix(call, suffix) {
				n++
			}
		}
		return n
	}

	settle("thread.settle")
	if callsTo("/sessions/sess-1/archive") != 1 || callsTo("/workspaces/ws-1/archive") != 1 {
		t.Fatalf("calls = %v", e.fake.Calls)
	}
	// The thread stays, settled, so it can be reopened.
	e.poll()
	shell := c.subscribe("orchestration.subscribeShell", map[string]any{})
	threads := shell.next()["snapshot"].(map[string]any)["threads"].([]any)
	var row map[string]any
	for _, th := range threads {
		if th.(map[string]any)["id"] == "sess-1" {
			row = th.(map[string]any)
		}
	}
	if row == nil || row["settledOverride"] != "settled" {
		t.Fatalf("settled row = %s", mustJSON(row))
	}

	settle("thread.unsettle")
	if callsTo("/workspaces/ws-1/unarchive") != 1 || callsTo("/sessions/sess-1/unarchive") != 1 {
		t.Fatalf("calls = %v", e.fake.Calls)
	}
}

// A hide rule for every section leaves pins alone, and pins travel both ways: Conductor's
// Pinned section shows as pinned threads, and pinning in T3 files the workspace there. T3's
// order for the pins is kept by the gateway.
func TestPinsFollowConductorsPinnedSection(t *testing.T) {
	e := newEnv(t, config.HideRule{Section: "*"})
	e.fake.Pin("ws-archie")
	e.poll()
	c := e.connect()
	rows := func() map[string]map[string]any {
		t.Helper()
		shell := c.subscribe("orchestration.subscribeShell", map[string]any{})
		out := map[string]map[string]any{}
		for _, th := range shell.next()["snapshot"].(map[string]any)["threads"].([]any) {
			row := th.(map[string]any)
			out[row["id"].(string)] = row
		}
		return out
	}
	pinned := func() map[string]bool {
		t.Helper()
		out := map[string]bool{}
		for id, row := range rows() {
			out[id] = row["pinnedAt"] != nil
		}
		return out
	}
	dispatch := func(kind, threadID string, extra ...string) {
		t.Helper()
		command := map[string]any{"type": kind, "commandId": "cmd-" + kind, "threadId": threadID}
		if len(extra) > 0 {
			command["orderKey"] = extra[0]
		}
		exit := c.call("orchestration.dispatchCommand", command)
		if exit["_tag"] != "Success" {
			t.Fatalf("%s = %s", kind, mustJSON(exit))
		}
	}

	if got := pinned(); !got["sess-archie"] || got["sess-1"] {
		t.Fatalf("pinned = %v, want only sess-archie", got)
	}
	dispatch("thread.unpin", "sess-archie")
	dispatch("thread.pin", "sess-1", "m")
	if e.fake.SectionOf("ws-archie") != "" || e.fake.SectionOf("ws-1") != "Pinned" {
		t.Fatalf("sections: ws-archie %q, ws-1 %q", e.fake.SectionOf("ws-archie"), e.fake.SectionOf("ws-1"))
	}
	e.poll()
	if got := pinned(); got["sess-archie"] || !got["sess-1"] {
		t.Fatalf("pinned after the swap = %v, want only sess-1", got)
	}
	if key := rows()["sess-1"]["pinOrderKey"]; key != "m" {
		t.Fatalf("pin order = %v, want m", key)
	}
	dispatch("thread.pin.reorder", "sess-1", "c")
	if key := rows()["sess-1"]["pinOrderKey"]; key != "c" {
		t.Fatalf("pin order after a move = %v, want c", key)
	}
}

func TestLaunchingAThread(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	launch := func(threadID string, strategy map[string]any) map[string]any {
		t.Helper()
		exit := c.call("orchestration.launchThread", map[string]any{
			"commandId": "launch-" + threadID, "threadId": threadID, "projectId": "proj-1", "title": "Add dark mode",
			"modelSelection": map[string]any{"instanceId": "conductor-codex", "model": "gpt-6-sol"},
			"runtimeMode":    "full-access", "interactionMode": "default", "workspaceStrategy": strategy,
			"initialMessage": map[string]any{"messageId": "first", "text": "Add dark mode", "attachments": []any{}},
		})
		if exit["_tag"] != "Success" {
			t.Fatalf("launch = %s", mustJSON(exit))
		}
		return exit["value"].(map[string]any)
	}

	// Settling the workspace's only thread archives it; starting a thread there reopens it.
	if exit := c.call("orchestration.dispatchCommand", map[string]any{
		"type": "thread.settle", "commandId": "settle", "threadId": "sess-1", "createdAt": time.Now().UTC().Format(time.RFC3339),
	}); exit["_tag"] != "Success" {
		t.Fatalf("settle = %s", mustJSON(exit))
	}
	inWorkspace := launch("thread-a", map[string]any{"type": "existing_worktree", "worktreePath": workspacePath("ws-1")})
	if w, err := e.hub.api.GetWorkspace(context.Background(), "ws-1"); err != nil || w.State != "ready" {
		t.Fatalf("workspace = %+v, %v", w, err)
	}
	// The thread keeps the id the client chose.
	if inWorkspace["threadId"] != "thread-a" {
		t.Fatalf("threadId = %v", inWorkspace["threadId"])
	}
	thread := inWorkspace["projection"].(map[string]any)["thread"].(map[string]any)
	if thread["worktreePath"] != workspacePath("ws-1") || thread["providerInstanceId"] != "conductor-codex" {
		t.Fatalf("thread = %s", mustJSON(thread))
	}

	// The branch picker lists the default branch, then each workspace as a branch checked out
	// in a worktree (most recently active first), then the remote's other branches.
	refs := strings.Fields(refNames(c, projectRoot("proj-1")))
	if len(refs) != 5 || refs[0] != "main" || refs[3] != "feature/login" || refs[4] != "release" ||
		!slices.Contains(refs[1:3], "fix-login@ws-1") || !slices.Contains(refs[1:3], "archie-nightly@ws-archie") {
		t.Fatalf("refs = %v", refs)
	}

	fresh := launch("thread-b", map[string]any{"type": "worktree", "baseRef": "origin/main"})
	if fresh["threadId"] != "thread-b" {
		t.Fatalf("threadId = %v", fresh["threadId"])
	}
	// While Conductor prepares the new workspace, the thread shows its setup, step by step.
	setup := c.subscribe("subscribeWorktreeSetup", map[string]any{"threadId": "thread-b"})
	var stages []string
	for phase := ""; phase != "done"; {
		value := setup.next()
		phase = value["phase"].(string)
		var states []string
		for _, s := range value["stages"].([]any) {
			states = append(states, s.(map[string]any)["status"].(string))
		}
		stages = append(stages, phase+":"+strings.Join(states, "/"))
	}
	if got := strings.Join(stages, " "); got != "running:running/pending running:done/running done:done/done" {
		t.Fatalf("setup = %s", got)
	}
	// A thread in a ready workspace has no setup to show.
	if v := c.subscribe("subscribeWorktreeSetup", map[string]any{"threadId": "thread-a"}).nextValue(); v != nil {
		t.Fatalf("setup of a ready workspace = %v", v)
	}
	// Once the new workspace moves, the gateway reads its sessions again. The one Conductor
	// opened it with stays out of view.
	e.fake.Now = func() time.Time { return time.Now().Add(time.Minute) }
	e.fake.Finish("thread-b")
	e.poll()
	shell := c.subscribe("orchestration.subscribeShell", map[string]any{})
	var ids []string
	for _, th := range shell.next()["snapshot"].(map[string]any)["threads"].([]any) {
		ids = append(ids, th.(map[string]any)["id"].(string))
	}
	if got := strings.Join(ids, ","); got != "sess-1,sess-archie,thread-a,thread-b" {
		t.Fatalf("threads = %s", got)
	}
}

// A sweep reads sessions only where a thread could show: not in workspaces a hide rule hides
// whole, nor in ones archived long ago.
func TestSweepSkipsHiddenAndLongArchivedWorkspaces(t *testing.T) {
	e := newEnv(t, config.HideRule{Section: "Archie"})
	e.fake.AddWorkspace("ws-old", "proj-1", "old-fix")
	e.fake.AddSession("sess-old", "ws-old", "Old fix", "Fix it")
	e.fake.ArchiveWorkspace("ws-old", time.Now().Add(-10*24*time.Hour))
	e.fake.AddWorkspace("ws-done", "proj-1", "done-fix")
	e.fake.AddSession("sess-done", "ws-done", "Done fix", "Fix it")
	e.fake.ArchiveWorkspace("ws-done", time.Now().Add(-time.Hour))
	e.poll()
	read := map[string]bool{}
	for _, call := range e.fake.Calls {
		read[call] = true
	}
	for ws, want := range map[string]bool{"ws-1": true, "ws-done": true, "ws-archie": false, "ws-old": false} {
		if got := read["GET /v0/workspaces/"+ws+"/sessions"]; got != want {
			t.Errorf("sessions of %s read = %v, want %v", ws, got, want)
		}
	}
}

// A sweep that fails part-way must read the remaining workspaces next time, not take them as
// already read.
func TestSweepThatFailsPartWayCatchesUpNextTime(t *testing.T) {
	var failed atomic.Bool
	e := newEnvWith(t, func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasSuffix(r.URL.Path, "/workspaces/ws-archie/sessions") && failed.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusTooManyRequests)
			return true
		}
		return false
	})
	if err := e.hub.PollOnce(context.Background()); err == nil {
		t.Fatal("the first sweep should have failed")
	}
	e.poll()
	e.hub.mu.Lock()
	_, ok := e.hub.threads["sess-archie"]
	e.hub.mu.Unlock()
	if !ok {
		t.Fatal("the workspace whose sessions failed to load was never read again")
	}
}

// Two transcript reads that overlap, such as a client opening a thread during a poll, must
// not hold every message twice.
func TestOverlappingTranscriptReadsKeepOneCopy(t *testing.T) {
	var gated atomic.Bool
	arrived := make(chan struct{}, 2)
	release := make(chan struct{})
	e := newEnvWith(t, func(w http.ResponseWriter, r *http.Request) bool {
		if gated.Load() && strings.HasSuffix(r.URL.Path, "/sessions/sess-1/messages") && r.Method == http.MethodGet {
			arrived <- struct{}{}
			<-release
		}
		return false
	})
	e.poll()
	e.hub.mu.Lock()
	e.hub.threads["sess-1"].Messages = nil
	e.hub.mu.Unlock()
	gated.Store(true)
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- e.hub.readNewMessages(context.Background(), "sess-1") }()
	}
	<-arrived
	<-arrived
	close(release)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	e.hub.mu.Lock()
	defer e.hub.mu.Unlock()
	seen := map[string]bool{}
	for _, m := range e.hub.threads["sess-1"].Messages {
		if seen[m.ID] {
			t.Fatalf("message %s is held twice", m.ID)
		}
		seen[m.ID] = true
	}
	if len(seen) == 0 {
		t.Fatal("no messages were read")
	}
}

// Stop holds the queue, as T3 asks, so the next queued message waits for Resume.
func TestStopHoldsTheQueueUntilResumed(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	command := func(fields map[string]any) {
		t.Helper()
		payload := map[string]any{"commandId": "cmd", "threadId": "sess-1", "createdAt": time.Now().UTC().Format(time.RFC3339)}
		for k, v := range fields {
			payload[k] = v
		}
		if exit := c.call("orchestration.dispatchCommand", payload); exit["_tag"] != "Success" {
			t.Fatalf("%v = %s", fields["type"], mustJSON(exit))
		}
	}
	send := func(messageID string) {
		command(map[string]any{
			"type": "message.dispatch", "messageId": messageID, "text": "Message " + messageID, "attachments": []any{},
			"dispatchMode": map[string]any{"type": "queue_after_active"}, "createdBy": "user", "creationSource": "web",
		})
	}
	queued := func() bool {
		e.hub.mu.Lock()
		defer e.hub.mu.Unlock()
		for _, p := range e.hub.threads["sess-1"].Pending {
			if p.MessageID == "msg-2" {
				return p.Queued
			}
		}
		return false
	}

	send("msg-1")
	e.poll()
	send("msg-2")
	command(map[string]any{"type": "run.interrupt", "runId": runID("sess-1", "msg-1"), "holdQueue": true})
	e.poll()
	if !queued() {
		t.Fatal("the queued message went after Stop")
	}
	command(map[string]any{"type": "queue.resume"})
	e.poll()
	if queued() {
		t.Fatal("the queued message did not go after Resume")
	}
}

// The desktop app sends preflights without an Origin header, so they must still be answered.
func TestPreflightWithoutOriginIsAllowed(t *testing.T) {
	e := newEnv(t)
	req, _ := http.NewRequest(http.MethodOptions, e.http.URL+"/.well-known/t3/environment", nil)
	req.Header.Set("Access-Control-Request-Method", "GET")
	req.Header.Set("Access-Control-Request-Headers", "b3,traceparent")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNoContent || res.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("preflight = %d, allow origin %q", res.StatusCode, res.Header.Get("Access-Control-Allow-Origin"))
	}
}

// refNames lists the branch picker's entries for a path, each worktree's after an @.
func refNames(c *client, cwd string) string {
	c.t.Helper()
	var names []string
	for _, r := range c.call("vcs.listRefs", map[string]any{"cwd": cwd})["value"].(map[string]any)["refs"].([]any) {
		ref := r.(map[string]any)
		name := ref["name"].(string)
		if path, ok := ref["worktreePath"].(string); ok {
			id, _ := workspaceIDOf(path)
			name += "@" + id
		}
		names = append(names, name)
	}
	return strings.Join(names, " ")
}

// Requests about a thread's checkout get answers T3 can show: the workspace's branch, and empty
// device and clone lists. Hidden workspaces stay out of the branch picker.
func TestCheckoutRequestsAnswer(t *testing.T) {
	e := newEnv(t, config.HideRule{Section: "Archie"})
	c := e.connect()
	if got := refNames(c, workspacePath("ws-1")); got != "main fix-login@ws-1 feature/login release" {
		t.Fatalf("refs = %s", got)
	}
	status := c.call("vcs.refreshStatus", map[string]any{"cwd": workspacePath("ws-1")})
	if status["_tag"] != "Success" || status["value"].(map[string]any)["refName"] != "fix-login" {
		t.Fatalf("refreshStatus = %s", mustJSON(status))
	}
	// T3 tells a worktree from the project's checkout by their roots.
	project := c.call("vcs.refreshStatus", map[string]any{"cwd": projectRoot("proj-1")})["value"].(map[string]any)
	if root := project["workingTree"].(map[string]any)["rootPath"]; root != projectRoot("proj-1") {
		t.Fatalf("project root = %v", root)
	}
	if local := c.subscribe("subscribeVcsStatus", map[string]any{"cwd": workspacePath("ws-1")}).next()["local"].(map[string]any); local["refName"] != "fix-login" {
		t.Fatalf("vcs status = %s", mustJSON(local))
	}
	if outside := c.call("vcs.refreshStatus", map[string]any{"cwd": "/tmp"}); outside["value"].(map[string]any)["isRepo"] != false {
		t.Fatalf("status outside Conductor = %s", mustJSON(outside))
	}
	c.subscribe("subscribeDeviceState", map[string]any{}).next()
	if clones := c.subscribe("subscribeProjectClones", map[string]any{}).nextValue(); len(clones.([]any)) != 0 {
		t.Fatalf("clones = %v", clones)
	}
}

// A file T3 uploads waits in the gateway until its message goes out, then lives in Conductor's
// session; T3 can show it at every step.
func TestAttachmentsTravelWithTheirMessage(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	image := []byte("\x89PNG\r\n\x1a\nnot really a png")
	download := func(attachmentID string) []byte {
		t.Helper()
		exit := c.call("assets.createUrl", map[string]any{"resource": map[string]any{"_tag": "attachment", "attachmentId": attachmentID, "fileName": "shot.png"}})
		if exit["_tag"] != "Success" {
			t.Fatalf("createUrl = %s", mustJSON(exit))
		}
		// No bearer token: an <img> sends none.
		res, err := http.Get(e.http.URL + exit["value"].(map[string]any)["relativeUrl"].(string))
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("download = %d %s", res.StatusCode, body)
		}
		return body
	}

	minted := c.call("attachments.createUploadUrl", map[string]any{"type": "image", "name": "shot.png", "mimeType": "image/png", "sizeBytes": len(image)})
	if minted["_tag"] != "Success" {
		t.Fatalf("createUploadUrl = %s", mustJSON(minted))
	}
	upload := minted["value"].(map[string]any)
	id := upload["attachmentId"].(string)
	res, err := http.Post(e.http.URL+upload["relativeUrl"].(string), "image/png", bytes.NewReader(image))
	if err != nil || res.StatusCode != http.StatusNoContent {
		t.Fatalf("upload = %v, %v", res, err)
	}
	if forged, _ := http.Post(e.http.URL+"/api/attachments/upload/"+strings.Repeat("a", 20)+".b", "image/png", bytes.NewReader(image)); forged.StatusCode != http.StatusForbidden {
		t.Fatalf("forged upload = %d", forged.StatusCode)
	}
	if got := download(id); !bytes.Equal(got, image) {
		t.Fatalf("held copy = %q", got)
	}

	// A message that is only a file.
	exit := c.call("orchestration.dispatchCommand", map[string]any{
		"type": "message.dispatch", "commandId": "cmd-file", "threadId": "sess-1", "messageId": "msg-file", "text": "",
		"attachments":  []any{map[string]any{"type": "image", "id": id, "name": "shot.png", "mimeType": "image/png", "sizeBytes": len(image)}},
		"dispatchMode": map[string]any{"type": "queue_after_active"}, "createdBy": "user", "creationSource": "web",
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if exit["_tag"] != "Success" {
		t.Fatalf("dispatch = %s", mustJSON(exit))
	}
	if _, held := e.hub.readUpload(id); held {
		t.Fatal("the gateway kept its copy after passing the file on")
	}
	e.poll()
	projection := c.call("orchestration.getThreadProjection", map[string]any{"threadId": "sess-1"})["value"].(map[string]any)
	var sent map[string]any
	for _, m := range projection["messages"].([]any) {
		if msg := m.(map[string]any); msg["role"] == "user" && len(msg["attachments"].([]any)) > 0 {
			sent = msg
		}
	}
	// Conductor's transcript names only the file's id and path; it still shows as an image.
	if sent == nil || sent["text"] != "" || mustJSON(sent["attachments"]) != mustJSON([]any{map[string]any{"type": "image", "id": id, "name": "shot.png", "mimeType": "image/png", "sizeBytes": 0}}) {
		t.Fatalf("sent message = %s", mustJSON(sent))
	}
	if got := download(id); !bytes.Equal(got, image) {
		t.Fatalf("Conductor's copy = %q", got)
	}

	// A new thread's first message can carry files too: the session starts empty, takes the
	// file, then the message.
	second := c.call("attachments.createUploadUrl", map[string]any{"type": "file", "name": "notes.txt", "mimeType": "text/plain", "sizeBytes": 5})["value"].(map[string]any)
	if res, err := http.Post(e.http.URL+second["relativeUrl"].(string), "text/plain", strings.NewReader("notes")); err != nil || res.StatusCode != http.StatusNoContent {
		t.Fatalf("upload = %v, %v", res, err)
	}
	launched := c.call("orchestration.launchThread", map[string]any{
		"commandId": "launch-file", "threadId": "thread-file", "projectId": "proj-1", "title": "Read my notes",
		"modelSelection": map[string]any{"instanceId": "conductor-claude", "model": "opus-5-5-1m"},
		"runtimeMode":    "full-access", "interactionMode": "default",
		"workspaceStrategy": map[string]any{"type": "existing_worktree", "worktreePath": workspacePath("ws-1")},
		"initialMessage": map[string]any{"messageId": "first-file", "text": "Read these", "attachments": []any{
			map[string]any{"type": "file", "id": second["attachmentId"], "name": "notes.txt", "mimeType": "text/plain", "sizeBytes": 5}}},
	})
	if launched["_tag"] != "Success" {
		t.Fatalf("launch = %s", mustJSON(launched))
	}
	e.poll()
	first := c.call("orchestration.getThreadProjection", map[string]any{"threadId": "thread-file"})["value"].(map[string]any)["messages"].([]any)[0].(map[string]any)
	if first["text"] != "Read these" || first["attachments"].([]any)[0].(map[string]any)["type"] != "file" {
		t.Fatalf("first message = %s", mustJSON(first))
	}

	missing := c.call("assets.createUrl", map[string]any{"resource": map[string]any{"_tag": "attachment", "attachmentId": newUUID()}})
	if missing["_tag"] != "Failure" || !strings.Contains(mustJSON(missing), "AssetAttachmentNotFoundError") {
		t.Fatalf("unknown attachment = %s", mustJSON(missing))
	}
}

// An image the agent reads shows in its tool row, and in a reply that links it by path. The row
// carries no bytes: T3 asks for each image by its place, or by the path linked, and the gateway
// serves it from the transcript.
func TestToolOutputImagesShow(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	e.fake.Wake("sess-1")
	png := []byte("\x89PNG\r\n\x1a\nscreenshot")
	e.fake.ReadImage("sess-1", "/home/sandbox/app/.context/shots/hero.png", "image/png", png)
	e.fake.Say("sess-1", "Here it is: ![Hero](/home/sandbox/app/.context/shots/hero.png)")
	e.poll()
	projection := c.call("orchestration.getThreadProjection", map[string]any{"threadId": "sess-1"})["value"].(map[string]any)
	var read map[string]any
	for _, raw := range projection["turnItems"].([]any) {
		if item := raw.(map[string]any); item["toolName"] == "Read" {
			read = item
		}
	}
	if read == nil || mustJSON(read["output"]) != `[{"mimeType":"image/png","type":"image"}]` {
		t.Fatalf("read item = %s", mustJSON(read))
	}

	fetch := func(resource map[string]any) []byte {
		t.Helper()
		exit := c.call("assets.createUrl", map[string]any{"resource": resource})
		if exit["_tag"] != "Success" {
			t.Fatalf("createUrl %v = %s", resource, mustJSON(exit))
		}
		check(t, "rpc:assets.createUrl:success", exit["value"])
		res, err := http.Get(e.http.URL + exit["value"].(map[string]any)["relativeUrl"].(string))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "image/png" {
			t.Fatalf("image = %d %s %q", res.StatusCode, res.Header.Get("Content-Type"), body)
		}
		return body
	}
	for _, resource := range []map[string]any{
		{"_tag": "tool-output-image", "threadId": "sess-1", "itemId": read["id"], "index": 0},
		{"_tag": "media-file", "threadId": "sess-1", "path": "/home/sandbox/app/.context/shots/hero.png"},
		// A path the reply wrote relative to the workspace.
		{"_tag": "media-file", "threadId": "sess-1", "path": ".context/shots/hero.png", "hostOnly": true},
	} {
		if got := fetch(resource); !bytes.Equal(got, png) {
			t.Fatalf("image %v = %q", resource, got)
		}
	}

	for _, resource := range []map[string]any{
		{"_tag": "tool-output-image", "threadId": "sess-1", "itemId": read["id"], "index": 1},
		{"_tag": "tool-output-image", "threadId": "sess-archie", "itemId": read["id"], "index": 0},
		// Only images the agent read can be served; Conductor cannot read the workspace.
		{"_tag": "media-file", "threadId": "sess-1", "path": "/home/sandbox/app/README.md"},
		{"_tag": "media-file", "threadId": "sess-1", "path": "shots/hero.png.bak"},
	} {
		if missing := c.call("assets.createUrl", map[string]any{"resource": resource}); missing["_tag"] != "Failure" || !strings.Contains(mustJSON(missing), "AssetWorkspaceAssetNotFoundError") {
			t.Fatalf("missing image %v = %s", resource, mustJSON(missing))
		}
	}
}

// A client may ask for an image before the thread's whole transcript is read: after a restart,
// the gateway holds only the end of threads no client has opened.
func TestImagesInTranscriptsNotYetReadWhole(t *testing.T) {
	// An interceptor that passes everything on stops the env polling, so the transcript is in
	// place before the gateway's first read.
	e := newEnvWith(t, func(http.ResponseWriter, *http.Request) bool { return false })
	e.fake.Wake("sess-1")
	png := []byte("\x89PNG\r\n\x1a\nolder screenshot")
	e.fake.ReadImage("sess-1", "/home/sandbox/app/shot.png", "image/png", png)
	// The gateway holds the last two pages, up to 200 messages.
	for i := range 250 {
		e.fake.Say("sess-1", fmt.Sprintf("Still looking (%d).", i))
	}
	e.poll()
	c := e.connect()
	e.hub.mu.Lock()
	th := e.hub.threads["sess-1"]
	_, held := th.linkedImage("/home/sandbox/app/shot.png")
	partial := th.Partial
	e.hub.mu.Unlock()
	if !partial || held {
		t.Fatalf("partial = %v, image held = %v; the test needs the image outside the end read", partial, held)
	}

	exit := c.call("assets.createUrl", map[string]any{"resource": map[string]any{"_tag": "media-file", "threadId": "sess-1", "path": "/home/sandbox/app/shot.png"}})
	if exit["_tag"] != "Success" {
		t.Fatalf("createUrl = %s", mustJSON(exit))
	}
	res, err := http.Get(e.http.URL + exit["value"].(map[string]any)["relativeUrl"].(string))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if !bytes.Equal(body, png) {
		t.Fatalf("image = %d %q", res.StatusCode, body)
	}
}

// A question the agent asks shows in the thread's timeline, and the thread waits on it. Conductor's
// API cannot answer it, so T3 is given nothing to answer; once answered in Conductor, the
// question shows the answer.
func TestQuestionsWaitForAnAnswerInConductor(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	thread := c.subscribe("orchestration.subscribeThread", map[string]any{"threadId": "sess-1"})
	thread.next()
	e.fake.Wake("sess-1")
	e.fake.Ask("sess-1", "Fix", "How should I fix it?", "Small fix", "Rewrite")
	e.poll()

	question := thread.until(func(v map[string]any) bool {
		kind, payload := eventOf(v)
		return kind == "turn-item.updated" && payload["type"] == "user_input_request"
	})
	_, item := eventOf(question)
	if item["status"] != "waiting" {
		t.Fatalf("question = %s", mustJSON(item))
	}
	asked := item["questions"].([]any)[0].(map[string]any)
	if asked["question"] != "How should I fix it?" || asked["header"] != "Fix" || len(asked["options"].([]any)) != 2 {
		t.Fatalf("asked = %s", mustJSON(asked))
	}
	projection := c.call("orchestration.getThreadProjection", map[string]any{"threadId": "sess-1"})["value"].(map[string]any)
	if requests := projection["runtimeRequests"].([]any); len(requests) != 0 {
		t.Fatalf("requests = %s", mustJSON(requests))
	}
	row := shellRow(e, "sess-1")
	if row["status"] != "waiting" || row["pendingRuntimeRequest"].(map[string]any)["id"] != item["requestId"] {
		t.Fatalf("waiting row = %s", mustJSON(row))
	}

	e.fake.Answer("sess-1", "Small fix")
	e.poll()
	answered := thread.until(func(v map[string]any) bool {
		kind, payload := eventOf(v)
		return kind == "turn-item.updated" && payload["type"] == "user_input_request" && payload["status"] == "completed"
	})
	if _, item := eventOf(answered); mustJSON(item["questionAnswer"].(map[string]any)["answers"]) != `{"q1":"Small fix"}` {
		t.Fatalf("answered = %s", mustJSON(item))
	}
	if row := shellRow(e, "sess-1"); row["status"] != "running" || row["pendingRuntimeRequest"] != nil {
		t.Fatalf("answered row = %s", mustJSON(row))
	}
}

func lastItem(projection map[string]any) map[string]any {
	items := projection["turnItems"].([]any)
	return items[len(items)-1].(map[string]any)
}

// Agent sessions run to thousands of messages, which Conductor serves 100 at a time. The whole
// transcript loads, in order, and a client that gives up does not make the next one start over.
func TestLongTranscriptsLoadWholeAndOnce(t *testing.T) {
	e := newEnv(t)
	var prompts []string
	for i := range 400 {
		prompts = append(prompts, fmt.Sprintf("Step %03d", i))
	}
	e.fake.AddSession("sess-long", "ws-1", "Long session", prompts...)
	e.poll()
	// The poll read the transcript's end for the sidebar; what follows is opening it.
	before := len(e.fake.Calls)

	gaveUp, cancel := context.WithCancel(context.Background())
	cancel()
	if err := e.hub.loadTranscript(gaveUp, "sess-long"); err == nil {
		t.Fatal("a client that gave up was told the transcript loaded")
	}
	if err := e.hub.loadTranscript(context.Background(), "sess-long"); err != nil {
		t.Fatal(err)
	}
	e.hub.mu.Lock()
	messages := len(e.hub.threads["sess-long"].Messages)
	var users []string
	for _, turn := range transcript.Parse(e.hub.threads["sess-long"].Messages) {
		users = append(users, turn.User.Text)
	}
	e.hub.mu.Unlock()
	if messages < 1000 || len(users) != 400 || users[0] != "Step 000" || users[399] != "Step 399" || !sort.StringsAreSorted(users) {
		t.Fatalf("loaded %d messages, %d prompts: first %q", messages, len(users), users[0])
	}
	reads := 0
	for _, call := range e.fake.Calls[before:] {
		if call == "GET /v0/sessions/sess-long/messages" {
			reads++
		}
	}
	// Pages are read 20 at once, so up to 19 past the end may be read before it is found.
	if pages := (messages + 99) / 100; reads > pages+19 {
		t.Fatalf("%d page reads for %d pages: the transcript was read more than once", reads, pages)
	}
}

// Conductor's workspace list leaves out each workspace's project. A workspace goes under the
// project with its repository, and when two projects share a repository it is read alone, once.
func TestWorkspacesFindTheirProjects(t *testing.T) {
	e := newEnv(t)
	e.fake.AddProject("proj-fork", "Widgets again", "https://github.com/acme/widgets")
	e.fake.AddWorkspace("ws-fork", "proj-fork", "fork-fix")
	e.fake.AddSession("sess-fork", "ws-fork", "Fix in the other project", "Fix it there")
	e.poll()
	e.poll()
	c := e.connect()
	projects := map[string]string{}
	for _, th := range c.subscribe("orchestration.subscribeShell", map[string]any{}).next()["snapshot"].(map[string]any)["threads"].([]any) {
		row := th.(map[string]any)
		projects[row["id"].(string)] = row["projectId"].(string)
	}
	if projects["sess-1"] != "proj-1" || projects["sess-fork"] != "proj-fork" {
		t.Fatalf("projects = %v", projects)
	}
	reads := 0
	for _, call := range e.fake.Calls {
		if call == "GET /v0/workspaces/ws-fork" || call == "GET /v0/workspaces/ws-1" {
			reads++
		}
	}
	if reads != 2 {
		t.Fatalf("workspaces read alone %d times over two sweeps, want once each", reads)
	}
}

func TestOnlyYourOwnWorkspacesShow(t *testing.T) {
	e := newEnv(t)
	e.fake.AddWorkspace("ws-teammate", "proj-1", "their-fix")
	e.fake.AddSession("sess-teammate", "ws-teammate", "Their fix", "Fix their thing")
	e.fake.SetCreator("ws-teammate", "user-2")
	e.poll()
	c := e.connect()
	var shown []string
	for _, th := range c.subscribe("orchestration.subscribeShell", map[string]any{}).next()["snapshot"].(map[string]any)["threads"].([]any) {
		shown = append(shown, th.(map[string]any)["id"].(string))
	}
	sort.Strings(shown)
	if want := []string{"sess-1", "sess-archie"}; !slices.Equal(shown, want) {
		t.Fatalf("threads = %v, want %v", shown, want)
	}
}

// A client that reconnects after a restart can act on a thread before the gateway has read it
// again; the command waits for the first sweep rather than failing.
func TestCommandsWaitForTheFirstSweep(t *testing.T) {
	// An interceptor that passes everything on, so the environment starts unswept.
	e := newEnvWith(t, func(http.ResponseWriter, *http.Request) bool { return false })
	c := e.connect()
	id := c.send("orchestration.dispatchCommand", map[string]any{
		"type": "thread.settle", "commandId": "settle", "threadId": "sess-1", "createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	e.poll()
	if exit := c.next(id)["exit"].(map[string]any); exit["_tag"] != "Success" {
		t.Fatalf("settle = %s", mustJSON(exit))
	}
}

// A command Conductor turns away for going too fast is tried again after the wait it asks for.
func TestCommandsRetryAfterARateLimit(t *testing.T) {
	var limited atomic.Bool
	e := newEnvWith(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/v0/sessions/sess-1/archive" && !limited.Swap(true) {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return true
		}
		return false
	})
	e.poll()
	c := e.connect()
	if exit := c.call("orchestration.dispatchCommand", map[string]any{
		"type": "thread.settle", "commandId": "settle", "threadId": "sess-1", "createdAt": time.Now().UTC().Format(time.RFC3339),
	}); exit["_tag"] != "Success" {
		t.Fatalf("settle = %s", mustJSON(exit))
	}
	if !limited.Load() {
		t.Fatal("the archive was never turned away")
	}
}

// shellRow is a thread's row in a fresh shell snapshot.
func shellRow(e *env, threadID string) map[string]any {
	e.t.Helper()
	for _, th := range e.connect().subscribe("orchestration.subscribeShell", map[string]any{}).next()["snapshot"].(map[string]any)["threads"].([]any) {
		if row := th.(map[string]any); row["id"] == threadID {
			return row
		}
	}
	e.t.Fatalf("no row for %s", threadID)
	return nil
}

// An agent can leave work running between turns and start a turn of its own when it is done.
// Conductor shows such a session as still working; so does T3, from the end of a transcript
// no client has opened.
func TestThreadsWaitingOnBackgroundWork(t *testing.T) {
	e := newEnv(t)
	e.fake.Background("sess-1", "Heartbeat: check back in 55 minutes")
	e.poll()
	row := shellRow(e, "sess-1")
	tasks, _ := row["pendingBackgroundTasks"].([]any)
	if len(tasks) != 1 {
		t.Fatalf("row = %s", mustJSON(row))
	}
	if task := tasks[0].(map[string]any); task["kind"] != "command" || task["awaited"] != true || task["description"] != "Heartbeat: check back in 55 minutes" {
		t.Fatalf("task = %s", mustJSON(task))
	}
	e.hub.mu.Lock()
	partial := e.hub.threads["sess-1"].Partial
	e.hub.mu.Unlock()
	if !partial {
		t.Fatal("the unopened thread's transcript was read whole")
	}

	e.fake.Wake("sess-1")
	e.poll()
	if row := shellRow(e, "sess-1"); row["status"] != "running" || row["activeRunId"] == nil {
		t.Fatalf("woken row = %s", mustJSON(row))
	}

	e.fake.Background("sess-1")
	e.fake.Finish("sess-1")
	e.poll()
	if row := shellRow(e, "sess-1"); row["status"] != "completed" || row["pendingBackgroundTasks"] != nil {
		t.Fatalf("finished row = %s", mustJSON(row))
	}
}

// A thread open in a client is polled on its own while its agent works, its new messages read
// alongside its status. A turn that ends between the two still shows ended after one poll.
func TestOpenThreadsArePolledOnTheirOwn(t *testing.T) {
	var e *env
	var armed atomic.Bool
	finished := make(chan struct{})
	e = newEnvWith(t, func(w http.ResponseWriter, r *http.Request) bool {
		if !armed.Load() || r.Method != http.MethodGet {
			return false
		}
		switch r.URL.Path {
		case "/v0/sessions/sess-1/messages":
			// The messages read come from just before the turn ends.
			armed.Store(false)
			e.fake.ServeHTTP(w, r)
			e.fake.Finish("sess-1")
			close(finished)
			return true
		case "/v0/sessions/sess-1/status":
			select {
			case <-finished:
			case <-time.After(2 * time.Second):
			}
		}
		return false
	})
	e.fake.AddSession("sess-2", "ws-1", "Other", "Something else")
	e.poll()
	c := e.connect()
	thread := c.subscribe("orchestration.subscribeThread", map[string]any{"threadId": "sess-1"})
	thread.next()
	e.fake.Wake("sess-1")
	e.fake.Wake("sess-2")
	e.poll()
	if row := shellRow(e, "sess-1"); row["status"] != "running" {
		t.Fatalf("woken row = %s", mustJSON(row))
	}

	before := len(e.fake.Calls)
	armed.Store(true)
	if err := e.hub.fastPoll(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if row := shellRow(e, "sess-1"); row["status"] != "completed" {
		t.Fatalf("row after one poll = %s", mustJSON(row))
	}
	if slices.Contains(e.fake.Calls[before:], "GET /v0/sessions/sess-2/status") {
		t.Fatal("a thread no client has open was polled with the open ones")
	}
}

// T3 keeps read state on the server only when the row says the server tracks it, so an
// unvisited row carries lastVisitedAt as null rather than leaving it out.
func TestVisitsAreKeptAndMarkUnreadSticks(t *testing.T) {
	e := newEnv(t)
	c := e.connect()
	dispatch := func(command map[string]any) map[string]any {
		t.Helper()
		command["commandId"] = "cmd-" + command["type"].(string)
		command["threadId"] = "sess-1"
		return c.call("orchestration.dispatchCommand", command)
	}

	row := shellRow(e, "sess-1")
	if visited, present := row["lastVisitedAt"]; !present || visited != nil {
		t.Fatalf("unvisited row = %s", mustJSON(row))
	}
	if row["latestRunId"] == nil || row["activeRunId"] != nil {
		t.Fatalf("sess-1 needs a finished turn: %s", mustJSON(row))
	}
	updatedAt := row["updatedAt"].(string)

	dispatch(map[string]any{"type": "thread.visit", "visitedAt": updatedAt})
	// A client whose copy of the thread lags sends an older visit.
	dispatch(map[string]any{"type": "thread.visit", "visitedAt": "2020-01-01T00:00:00.000Z"})
	if got := shellRow(e, "sess-1")["lastVisitedAt"]; got != updatedAt {
		t.Fatalf("visited = %v, want %s", got, updatedAt)
	}

	if exit := dispatch(map[string]any{"type": "thread.mark-unread"}); exit["_tag"] != "Success" {
		t.Fatalf("mark-unread = %s", mustJSON(exit))
	}
	ended, _ := time.Parse(time.RFC3339Nano, updatedAt)
	want := ended.Add(-time.Millisecond).UTC().Format("2006-01-02T15:04:05.000Z")
	if got := shellRow(e, "sess-1")["lastVisitedAt"]; got != want {
		t.Fatalf("after mark-unread = %v, want %s", got, want)
	}
}

// Conductor's workspace activity moves whenever any of its sessions works. T3 reads an idle
// thread's updatedAt as when its latest turn ended, so a thread takes it from its own
// transcript, or a sibling's turn would show it unread again.
func TestASiblingsTurnLeavesAThreadRead(t *testing.T) {
	e := newEnv(t)
	e.fake.AddSession("sess-2", "ws-1", "Tidy the CSS", "Tidy the CSS")
	e.poll()
	c := e.connect()
	updatedAt := shellRow(e, "sess-1")["updatedAt"].(string)
	if exit := c.call("orchestration.dispatchCommand", map[string]any{
		"type": "thread.visit", "commandId": "visit", "threadId": "sess-1", "visitedAt": updatedAt,
	}); exit["_tag"] != "Success" {
		t.Fatalf("visit = %s", mustJSON(exit))
	}

	e.fake.Now = func() time.Time { return time.Now().Add(time.Minute) }
	e.fake.Wake("sess-2")
	e.fake.Finish("sess-2")
	e.poll()
	if row := shellRow(e, "sess-1"); row["updatedAt"] != updatedAt || row["lastVisitedAt"] != updatedAt {
		t.Fatalf("sess-1 after its sibling's turn = %s, want updatedAt and lastVisitedAt %s", mustJSON(row), updatedAt)
	}
	if got := shellRow(e, "sess-2")["updatedAt"]; got == updatedAt {
		t.Fatalf("sess-2's own turn did not move its updatedAt from %s", got)
	}
}
