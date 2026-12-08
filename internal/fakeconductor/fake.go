// Package fakeconductor is an in-memory Conductor API for tests and local trials. It speaks
// the parts of the API the gateway uses, and its agent answers each prompt in Claude Agent SDK
// format.
package fakeconductor

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
)

type Fake struct {
	// How long the agent takes to answer. Zero leaves turns running until Finish.
	ReplyAfter time.Duration
	Now        func() time.Time

	mu         sync.Mutex
	projects   []conductor.Project
	sections   []conductor.Section
	workspaces map[string]*conductor.Workspace
	sessions   map[string]*session
	nextID     int
	// Session attachments by id, and the bytes uploaded to their presigned URLs.
	files map[string]*file
	// Calls by method and path, for tests.
	Calls []string
}

type file struct {
	sessionID, name, contentType string
	size                         int64
	data                         []byte
	uploaded                     bool
}

// storagePath stands in for the presigned storage URLs Conductor hands out. Like those, it
// takes no API key.
const storagePath = "/_storage/"

type session struct {
	conductor.Session
	workspaceID string
	status      string
	messages    []conductor.Message
	// The prompt the running turn answers.
	turnID string
	// Conductor reports a session idle for a moment after a send, until the turn starts.
	starting bool
	// The tool call of the question the agent last asked, and its text.
	question, questionText string
}

// UserID is the member the fake's API key belongs to. Workspaces are theirs unless
// SetCreator says otherwise.
const UserID = "user-1"

func New() *Fake {
	// Every Conductor account has a Pinned section, empty or not.
	pinned := conductor.Section{ID: "00000000-0000-4000-8000-000000000001", Name: "Pinned", Kind: "pinned", WorkspaceIDs: []string{}}
	return &Fake{Now: time.Now, workspaces: map[string]*conductor.Workspace{}, sessions: map[string]*session{}, sections: []conductor.Section{pinned}, files: map[string]*file{}}
}

func (f *Fake) stamp() string { return f.Now().UTC().Format("2006-01-02T15:04:05.000Z") }

func (f *Fake) id(prefix string) string {
	f.nextID++
	return fmt.Sprintf("%s-%d", prefix, f.nextID)
}

func (f *Fake) AddProject(id, name, remote string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.projects = append(f.projects, conductor.Project{ID: id, Name: name, GitRemote: remote})
}

func (f *Fake) AddSection(name string, workspaceIDs ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sections = append(f.sections, conductor.Section{ID: f.id("section"), Name: name, Kind: "custom", WorkspaceIDs: workspaceIDs})
}

// Pin moves a workspace into the Pinned section, as pinning it in Conductor does.
func (f *Fake) Pin(workspaceID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fileWorkspace(workspaceID, f.sections[0].ID)
}

// SectionOf names the section a workspace is in, or "" for none.
func (f *Fake) SectionOf(workspaceID string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.sections {
		for _, id := range s.WorkspaceIDs {
			if id == workspaceID {
				return s.Name
			}
		}
	}
	return ""
}

// fileWorkspace moves a workspace into one section, or none for an empty id. False when no
// section has that id.
func (f *Fake) fileWorkspace(workspaceID, sectionID string) bool {
	found := sectionID == ""
	for i := range f.sections {
		s := &f.sections[i]
		kept := []string{}
		for _, id := range s.WorkspaceIDs {
			if id != workspaceID {
				kept = append(kept, id)
			}
		}
		if s.ID == sectionID {
			kept = append(kept, workspaceID)
			found = true
		}
		s.WorkspaceIDs = kept
	}
	return found
}

func (f *Fake) AddWorkspace(id, projectID, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.stamp()
	f.workspaces[id] = &conductor.Workspace{ID: id, ProjectID: projectID, Name: name, State: "ready", RepoURL: f.remoteOf(projectID), CreatedAt: now, LastActivityAt: now, CreatorID: UserID}
}

// SetCreator gives a workspace to another member, as a teammate's would be.
func (f *Fake) SetCreator(workspaceID, userID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.workspaces[workspaceID].CreatorID = userID
}

// remoteOf is a project's git remote, which Conductor gives each of its workspaces as repoUrl.
func (f *Fake) remoteOf(projectID string) string {
	for _, p := range f.projects {
		if p.ID == projectID {
			return p.GitRemote
		}
	}
	return ""
}

// advanceSetup moves a workspace being prepared one step on each status read: preparing, then
// the setup script, then ready.
func (f *Fake) advanceSetup(w *conductor.Workspace) {
	if w.State != "initializing" {
		return
	}
	if w.LifecycleStep == "preparing" {
		w.LifecycleStep = "setting_up"
		return
	}
	w.State, w.LifecycleStep = "ready", ""
}

// ArchiveWorkspace archives a workspace whose last activity was at a given time.
func (f *Fake) ArchiveWorkspace(id string, lastActivity time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w := f.workspaces[id]
	w.State = "archived"
	w.LastActivityAt = lastActivity.UTC().Format("2006-01-02T15:04:05.000Z")
}

func (f *Fake) appendMessage(s *session, kind string, content any) {
	raw, _ := json.Marshal(content)
	s.messages = append(s.messages, conductor.Message{
		ID: f.id("message"), SessionID: s.ID, SessionIndex: len(s.messages), Type: kind, Content: raw, ReceivedAt: f.stamp(),
	})
	if w := f.workspaces[s.workspaceID]; w != nil {
		w.LastActivityAt = f.stamp()
	}
}

// appendPrompt records a prompt as real Conductor does: under an id of its own, whatever id
// the caller sent, with the text in `message`.
func (f *Fake) appendPrompt(s *session, text string, attachmentIDs []string) string {
	turnID := f.id("turn")
	content := map[string]any{
		"eventId": f.id("event"), "type": "userMessage", "id": turnID, "deliveryAttemptId": turnID, "turnId": turnID,
		"message": text, "state": "sent", "senderApiKeyName": "T3 Code",
	}
	if len(attachmentIDs) > 0 {
		var attachments []map[string]any
		for _, id := range attachmentIDs {
			// Real Conductor names only the file's id and where it put the file.
			attachments = append(attachments, map[string]any{
				"assetId": id, "relativePath": ".context/attachments/assets/" + id + "/" + f.files[id].name,
			})
		}
		content["attachments"] = attachments
	}
	f.appendMessage(s, "userMessage", content)
	return turnID
}

// agent records one agent event in Conductor's envelope.
func (f *Fake) agent(s *session, turnID string, payload map[string]any) {
	f.appendMessage(s, "agent", map[string]any{
		"eventId": f.id("event"), "type": "agent", "rawPayload": payload, "userMessageId": turnID, "turnId": turnID,
	})
}

// appendAnswer records a Claude turn the way Conductor relays one: lifecycle and system
// events around the SDK's assistant, tool result and result messages.
func (f *Fake) appendAnswer(s *session, turnID, prompt string) {
	toolID := f.id("tool")
	messageID := f.id("msg")
	f.agent(s, turnID, map[string]any{"type": "system", "subtype": "session_state_changed", "state": "running"})
	f.agent(s, turnID, map[string]any{"type": "command_lifecycle", "state": "started"})
	f.agent(s, turnID, map[string]any{"type": "system", "subtype": "init", "model": "claude-opus-5-5"})
	f.agent(s, turnID, map[string]any{"type": "rate_limit_event", "rate_limit_info": map[string]any{"status": "allowed"}})
	f.agent(s, turnID, map[string]any{"type": "assistant", "message": map[string]any{"id": messageID, "role": "assistant", "content": []any{
		map[string]any{"type": "thinking", "thinking": "Looking at the workspace first."},
	}}})
	f.agent(s, turnID, map[string]any{"type": "assistant", "message": map[string]any{"id": messageID, "role": "assistant", "content": []any{
		map[string]any{"type": "tool_use", "id": toolID, "name": "Bash", "input": map[string]any{"command": "git status --short"}},
	}}})
	f.agent(s, turnID, map[string]any{"type": "user", "message": map[string]any{"role": "user", "content": []any{
		map[string]any{"type": "tool_result", "tool_use_id": toolID, "content": " M README.md"},
	}}})
	f.agent(s, turnID, map[string]any{"type": "assistant", "message": map[string]any{"id": f.id("msg"), "role": "assistant", "content": []any{
		map[string]any{"type": "text", "text": "Done: " + prompt},
	}}})
	f.agent(s, turnID, map[string]any{"type": "result", "subtype": "success", "is_error": false, "stop_reason": "end_turn"})
	f.agent(s, turnID, map[string]any{"type": "command_lifecycle", "state": "completed"})
	f.agent(s, turnID, map[string]any{"type": "system", "subtype": "session_state_changed", "state": "idle"})
}

// AddSession adds a session whose transcript already holds each prompt with an answer.
func (f *Fake) AddSession(id, workspaceID, name string, prompts ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := &session{Session: conductor.Session{ID: id, Name: name, Model: "opus-5-5-1m", Effort: "high"}, workspaceID: workspaceID, status: "idle"}
	f.sessions[id] = s
	for _, prompt := range prompts {
		s.turnID = f.appendPrompt(s, prompt, nil)
		f.appendAnswer(s, s.turnID, prompt)
	}
}

// Background records the commands an idle session's agent left running, as Claude lists them
// whenever they change. None means they all finished.
func (f *Fake) Background(sessionID string, descriptions ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sessions[sessionID]
	tasks := []any{}
	for _, d := range descriptions {
		tasks = append(tasks, map[string]any{"task_id": f.id("task"), "task_type": "local_bash", "description": d})
	}
	f.agent(s, s.turnID, map[string]any{"type": "system", "subtype": "background_tasks_changed", "tasks": tasks})
}

// Wake starts a turn the agent begins itself, as when background work it waits on finishes.
// Conductor files it under the last prompt. Finish ends it.
func (f *Fake) Wake(sessionID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sessions[sessionID]
	f.agent(s, s.turnID, map[string]any{"type": "system", "subtype": "session_state_changed", "state": "running"})
	f.agent(s, s.turnID, map[string]any{"type": "command_lifecycle", "state": "started", "wakeup_source": "schedule_wakeup"})
	s.status = "working"
}

// ReadImage has a working session's agent read an image file, which Claude's Read tool returns
// as a base64 image block.
func (f *Fake) ReadImage(sessionID, path, mimeType string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sessions[sessionID]
	toolID := f.id("tool")
	f.agent(s, s.turnID, map[string]any{"type": "assistant", "message": map[string]any{"id": f.id("msg"), "role": "assistant", "content": []any{
		map[string]any{"type": "tool_use", "id": toolID, "name": "Read", "input": map[string]any{"file_path": path}},
	}}})
	f.agent(s, s.turnID, map[string]any{"type": "user", "message": map[string]any{"role": "user", "content": []any{
		map[string]any{"type": "tool_result", "tool_use_id": toolID, "content": []any{
			map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": mimeType, "data": base64.StdEncoding.EncodeToString(data)}},
		}},
	}}})
}

// Say has a working session's agent write a reply, such as one that links an image it read.
func (f *Fake) Say(sessionID, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sessions[sessionID]
	f.agent(s, s.turnID, map[string]any{"type": "assistant", "message": map[string]any{"id": f.id("msg"), "role": "assistant", "content": []any{
		map[string]any{"type": "text", "text": text},
	}}})
}

// Ask has a working session's agent ask the user a question with AskUserQuestion. Conductor
// marks the session as needing action until its own app sends the answer; see Answer. Whether
// the status API then says working is unverified.
func (f *Fake) Ask(sessionID, header, question string, options ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sessions[sessionID]
	var opts []any
	for _, o := range options {
		opts = append(opts, map[string]any{"label": o, "description": "Choose " + o})
	}
	s.question = f.id("tool")
	s.questionText = question
	f.agent(s, s.turnID, map[string]any{"type": "assistant", "message": map[string]any{"id": f.id("msg"), "role": "assistant", "content": []any{
		map[string]any{"type": "tool_use", "id": s.question, "name": "AskUserQuestion", "input": map[string]any{"questions": []any{
			map[string]any{"question": question, "header": header, "multiSelect": false, "options": opts},
		}}},
	}}})
	f.agent(s, s.turnID, map[string]any{"type": "system", "subtype": "session_state_changed", "state": "requires_action"})
}

// Answer answers the question a session's agent asked, as Conductor's own app does.
func (f *Fake) Answer(sessionID, answer string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sessions[sessionID]
	f.agent(s, s.turnID, map[string]any{"type": "system", "subtype": "session_state_changed", "state": "running"})
	f.agent(s, s.turnID, map[string]any{
		"type": "user",
		"message": map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "tool_result", "tool_use_id": s.question, "content": fmt.Sprintf("The user answered: %q=%q.", s.questionText, answer)},
		}},
		"tool_use_result": map[string]any{"answers": map[string]any{s.questionText: answer}},
	})
}

// Finish ends a session's running turn with an answer.
func (f *Fake) Finish(sessionID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sessions[sessionID]
	if s == nil || s.status != "working" {
		return
	}
	prompt := ""
	for i := len(s.messages) - 1; i >= 0; i-- {
		var content struct {
			Message string `json:"message"`
		}
		if s.messages[i].Type == "userMessage" && json.Unmarshal(s.messages[i].Content, &content) == nil {
			prompt = content.Message
			break
		}
	}
	f.appendAnswer(s, s.turnID, prompt)
	s.status, s.starting = "idle", false
}

// startTurn takes a prompt. The caller's message id is ignored, as real Conductor ignores it.
func (f *Fake) startTurn(s *session, _ string, text string, attachmentIDs ...string) {
	s.turnID = f.appendPrompt(s, text, attachmentIDs)
	s.status, s.starting = "working", true
	if f.ReplyAfter > 0 {
		id := s.ID
		time.AfterFunc(f.ReplyAfter, func() { f.Finish(id) })
	}
}

func (f *Fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.Calls = append(f.Calls, r.Method+" "+r.URL.Path)
	f.mu.Unlock()
	if id, ok := strings.CutPrefix(r.URL.Path, storagePath); ok {
		f.storage(w, r, id)
		return
	}
	if r.Header.Get("Authorization") != "Bearer test-key" {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"userMessage": "Invalid API key."})
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/me":
		writeJSON(w, http.StatusOK, map[string]string{"userId": UserID, "authMethod": "api-key"})
	case r.Method == http.MethodGet && r.URL.Path == "/v0/projects":
		writePage(w, r, f.projects)
	case r.Method == http.MethodGet && r.URL.Path == "/v0/sections":
		writePage(w, r, f.sections)
	case r.Method == http.MethodGet && r.URL.Path == "/v0/workspaces":
		writePage(w, r, f.listWorkspaces(r))
	case r.Method == http.MethodPost && r.URL.Path == "/v0/workspaces":
		f.createWorkspace(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/v0/sessions":
		f.createSession(w, r)
	case r.Method == http.MethodGet && len(parts) == 3 && parts[1] == "workspaces":
		ws := f.workspaces[parts[2]]
		if ws == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"userMessage": "No such workspace."})
			return
		}
		writeJSON(w, http.StatusOK, ws)
	case r.Method == http.MethodGet && len(parts) == 4 && parts[1] == "workspaces" && parts[3] == "status":
		ws := f.workspaces[parts[2]]
		if ws == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"userMessage": "No such workspace."})
			return
		}
		f.advanceSetup(ws)
		writeJSON(w, http.StatusOK, conductor.WorkspaceStatus{WorkspaceID: ws.ID, Status: ws.State, LifecycleStep: ws.LifecycleStep, UpdatedAt: f.stamp()})
	case len(parts) == 4 && parts[1] == "workspaces" && parts[3] == "sessions":
		var out []conductor.Session
		for _, s := range f.sortedSessions() {
			if s.workspaceID == parts[2] {
				out = append(out, s.Session)
			}
		}
		writePage(w, r, out)
	case r.Method == http.MethodPut && len(parts) == 4 && parts[1] == "workspaces" && parts[3] == "section":
		var body struct {
			SectionID *string `json:"sectionId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		sectionID := ""
		if body.SectionID != nil {
			sectionID = *body.SectionID
		}
		if f.workspaces[parts[2]] == nil || !f.fileWorkspace(parts[2], sectionID) {
			writeJSON(w, http.StatusNotFound, map[string]string{"userMessage": "Not found."})
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	case len(parts) == 4 && parts[1] == "workspaces" && (parts[3] == "archive" || parts[3] == "unarchive"):
		ws := f.workspaces[parts[2]]
		if ws == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"userMessage": "No such workspace."})
			return
		}
		ws.State = map[string]string{"archive": "archived", "unarchive": "ready"}[parts[3]]
		writeJSON(w, http.StatusOK, map[string]any{})
	case len(parts) >= 3 && parts[1] == "sessions":
		f.sessionRoute(w, r, parts)
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"userMessage": "Not found."})
	}
}

func (f *Fake) sortedSessions() []*session {
	out := make([]*session, 0, len(f.sessions))
	for _, s := range f.sessions {
		out = append(out, s)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out
}

func (f *Fake) listWorkspaces(r *http.Request) []conductor.Workspace {
	includeArchived := r.URL.Query().Get("includeArchived") == "true"
	since, _ := time.Parse(time.RFC3339, r.URL.Query().Get("since"))
	creator := r.URL.Query().Get("creator")
	var out []conductor.Workspace
	for _, w := range f.workspaces {
		if w.State == "archived" && !includeArchived {
			continue
		}
		if last, _ := time.Parse(time.RFC3339Nano, w.LastActivityAt); last.Before(since) {
			continue
		}
		if creator != "" && w.CreatorID != creator {
			continue
		}
		// Conductor's workspace list leaves the project out; reading one workspace gives it.
		listed := *w
		listed.ProjectID = ""
		out = append(out, listed)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out
}

func (f *Fake) createWorkspace(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ProjectID string `json:"projectId"`
		Message   string `json:"message"`
		Model     string `json:"model"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	wsID := f.id("workspace")
	now := f.stamp()
	// Conductor prepares a new workspace's machine before it is ready; see advanceSetup.
	f.workspaces[wsID] = &conductor.Workspace{ID: wsID, ProjectID: in.ProjectID, Name: "new-workspace-" + wsID, State: "initializing", LifecycleStep: "preparing", RepoURL: f.remoteOf(in.ProjectID), CreatedAt: now, LastActivityAt: now, CreatorID: UserID}
	s := &session{Session: conductor.Session{ID: f.id("session"), Name: "New session", Model: in.Model}, workspaceID: wsID, status: "idle"}
	f.sessions[s.ID] = s
	if in.Message != "" {
		f.startTurn(s, f.id("prompt"), in.Message)
	}
	writeJSON(w, http.StatusOK, conductor.CreatedWorkspace{WorkspaceID: wsID, SessionID: s.ID})
}

// storage serves the presigned upload and download URLs.
func (f *Fake) storage(w http.ResponseWriter, r *http.Request, id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a := f.files[id]
	if a == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	switch r.Method {
	case http.MethodPut:
		data, _ := io.ReadAll(r.Body)
		if int64(len(data)) != a.size {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		a.data, a.uploaded = data, true
	case http.MethodGet:
		w.Header().Set("Content-Type", a.contentType)
		_, _ = w.Write(a.data)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (f *Fake) createSession(w http.ResponseWriter, r *http.Request) {
	var in struct {
		WorkspaceID string `json:"workspaceId"`
		SessionID   string `json:"sessionId"`
		Name        string `json:"name"`
		Model       string `json:"model"`
		MessageID   string `json:"messageId"`
		Message     string `json:"message"`
	}
	_ = json.NewDecoder(r.Body).Decode(&in)
	if f.workspaces[in.WorkspaceID] == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"userMessage": "No such workspace."})
		return
	}
	s := &session{Session: conductor.Session{ID: firstNonEmpty(in.SessionID, f.id("session")), Name: in.Name, Model: in.Model}, workspaceID: in.WorkspaceID, status: "idle"}
	f.sessions[s.ID] = s
	if in.Message != "" {
		f.startTurn(s, firstNonEmpty(in.MessageID, f.id("prompt")), in.Message)
	}
	writeJSON(w, http.StatusOK, s.Session)
}

func (f *Fake) sessionRoute(w http.ResponseWriter, r *http.Request, parts []string) {
	s := f.sessions[parts[2]]
	if s == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"userMessage": "No such session."})
		return
	}
	action := ""
	if len(parts) == 4 {
		action = parts[3]
	}
	switch {
	case action == "status":
		status := s.status
		if s.starting {
			// The first read after a send still finds the session idle.
			status, s.starting = "idle", false
		}
		writeJSON(w, http.StatusOK, conductor.SessionStatus{WorkspaceID: s.workspaceID, SessionID: s.ID, Status: status, UpdatedAt: f.stamp()})
	case action == "messages" && r.Method == http.MethodGet:
		after := r.URL.Query().Get("after")
		var out []conductor.Message
		found := after == ""
		for _, m := range s.messages {
			if found {
				out = append(out, m)
			}
			if m.ID == after {
				found = true
			}
		}
		writePage(w, r, out)
	case action == "messages":
		var in struct {
			MessageID   string `json:"messageId"`
			Message     string `json:"message"`
			Attachments []struct {
				ID string `json:"id"`
			} `json:"attachments"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		if s.status == "working" {
			writeJSON(w, http.StatusConflict, map[string]string{"userMessage": "The agent is still working."})
			return
		}
		var ids []string
		for _, a := range in.Attachments {
			if file := f.files[a.ID]; file == nil || file.sessionID != s.ID || !file.uploaded {
				writeJSON(w, http.StatusBadRequest, map[string]string{"userMessage": "Attachment " + a.ID + " was not uploaded to this session."})
				return
			}
			ids = append(ids, a.ID)
		}
		f.startTurn(s, firstNonEmpty(in.MessageID, f.id("prompt")), in.Message, ids...)
		writeJSON(w, http.StatusOK, conductor.MessageReceipt{MessageID: in.MessageID, State: "sent"})
	case action == "attachments" && r.Method == http.MethodPost:
		var in conductor.CreateAttachmentInput
		_ = json.NewDecoder(r.Body).Decode(&in)
		id := firstNonEmpty(in.AttachmentID, f.id("attachment"))
		f.files[id] = &file{sessionID: s.ID, name: in.Filename, contentType: in.ContentType, size: in.ByteSize}
		var out conductor.AttachmentUpload
		out.Attachment.ID, out.Attachment.Path = id, ".context/attachments/"+in.Filename
		out.Upload.URL = "http://" + r.Host + storagePath + id
		out.Upload.Headers = map[string]string{"Content-Type": in.ContentType}
		writeJSON(w, http.StatusOK, out)
	case len(parts) == 5 && parts[3] == "attachments" && r.Method == http.MethodGet:
		a := f.files[parts[4]]
		if a == nil || a.sessionID != s.ID || !a.uploaded {
			writeJSON(w, http.StatusNotFound, map[string]string{"userMessage": "No such attachment."})
			return
		}
		var out conductor.Attachment
		out.Attachment.ID, out.Attachment.ContentType, out.Attachment.ByteSize = parts[4], &a.contentType, &a.size
		out.Download.URL = "http://" + r.Host + storagePath + parts[4]
		writeJSON(w, http.StatusOK, out)
	case action == "cancel":
		if s.status == "working" {
			// Conductor records the session going idle, with no result for the cut-off turn.
			f.agent(s, s.turnID, map[string]any{"type": "system", "subtype": "session_state_changed", "state": "idle"})
		}
		s.status, s.starting = "idle", false
		writeJSON(w, http.StatusOK, map[string]any{})
	case action == "rename":
		var in struct {
			Name string `json:"name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		s.Name = in.Name
		writeJSON(w, http.StatusOK, s.Session)
	case action == "archive":
		s.ArchivedAt = f.stamp()
		writeJSON(w, http.StatusOK, map[string]any{})
	case action == "unarchive":
		s.ArchivedAt = ""
		writeJSON(w, http.StatusOK, map[string]any{})
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"userMessage": "Not found."})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writePage[T any](w http.ResponseWriter, r *http.Request, items []T) {
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
	// Conductor serves at most 100 items a page, whatever the limit asked for.
	if err != nil || limit <= 0 || limit > 100 {
		limit = 100
	}
	end := min(offset+limit, len(items))
	page := []T{}
	if offset < len(items) {
		page = items[offset:end]
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": page, "offset": offset, "hasMore": end < len(items)})
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
