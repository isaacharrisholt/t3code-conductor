// Package transcript turns a Conductor session's messages into turns.
//
// Conductor leaves message `content` untyped: prompts are `userMessage` envelopes and agent
// output wraps the agent's native event (Claude SDK or Codex) in `rawPayload`. Only known
// fields are read, so a format change degrades to missing rows, never a broken thread.
package transcript

import (
	"encoding/json"
	"mime"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
)

type Kind string

const (
	Assistant Kind = "assistant"
	Reasoning Kind = "reasoning"
	Tool      Kind = "tool"
	Error     Kind = "error"
)

type UserMessage struct {
	// The id the gateway sent with the prompt when there is one, else Conductor's message id.
	MessageID   string
	Text        string
	At          string
	Attachments []Attachment
	// The prompt comes before the part of the transcript that was read, so only its id is
	// known, from the agent output that answers it; At is when that output starts.
	Unread bool
}

// Attachment is a file sent with a prompt. Conductor keeps the bytes; ID fetches them.
type Attachment struct {
	ID       string
	Name     string
	MimeType string
	// Zero when Conductor did not say.
	Size int64
}

type Entry struct {
	Kind Kind
	ID   string
	// Assistant or reasoning text, or an error message.
	Text string
	At   string

	// Tool calls only.
	Name        string
	Input       any
	Output      string
	Failed      bool
	Done        bool
	CompletedAt string
	// Images the tool returned, such as a screenshot Claude read.
	Images []Image
	// AskUserQuestion only: the answers given, by question text.
	Answers map[string]string
}

// Image is an image a tool returned, as base64.
type Image struct {
	MimeType string
	Data     string
}

type Ended struct {
	At string
	// Empty when the turn succeeded.
	Failure string
}

type Turn struct {
	// Nil for agent output that arrived before any prompt in the transcript.
	User    *UserMessage
	Entries []Entry
	Ended   *Ended
}

type object = map[string]any

// Parse reads messages in session order into turns.
func Parse(messages []conductor.Message) []Turn {
	r := &Reader{}
	r.Read(messages)
	return r.Turns()
}

// Reader reads a transcript into turns as it grows. Conductor's transcripts only grow, and a
// long one takes about a second to read whole, so a Reader reads each message once.
type Reader struct {
	p          parser
	background []BackgroundTask
	// How many messages were read, and the session index of the last.
	read int
	last int
}

// Read reads messages that come after every message read so far, in any order among
// themselves. When one comes before the end already read, it reads none and returns false;
// the transcript then needs reading again with a new Reader.
func (r *Reader) Read(messages []conductor.Message) bool {
	ordered := bySessionIndex(messages)
	if len(ordered) == 0 {
		return true
	}
	if r.read > 0 && ordered[0].SessionIndex <= r.last {
		return false
	}
	for _, m := range ordered {
		if user := promptOf(m); user != nil {
			r.p.turns = append(r.p.turns, &Turn{User: user})
			continue
		}
		payload := rawPayloadOf(m)
		if tasks, ok := backgroundTasksOf(payload); ok {
			r.background = tasks
		}
		r.p.answering(m)
		r.p.applyAgentMessage(m, payload)
	}
	r.read += len(ordered)
	r.last = ordered[len(ordered)-1].SessionIndex
	return true
}

// Turns is the transcript read so far, as turns. They are copies: later reads leave them be.
func (r *Reader) Turns() []Turn {
	turns := make([]Turn, len(r.p.turns))
	for i, t := range r.p.turns {
		turns[i] = *t
		turns[i].Entries = append([]Entry(nil), t.Entries...)
		if t.Ended != nil {
			ended := *t.Ended
			turns[i].Ended = &ended
		}
	}
	return turns
}

// Background is the work the agent has running in the background as of the transcript's last
// word on it.
func (r *Reader) Background() []BackgroundTask {
	return append([]BackgroundTask(nil), r.background...)
}

// answering starts the turn of a prompt the transcript read does not hold, when it is only the
// transcript's end: Conductor tags agent output with the prompt it answers.
func (p *parser) answering(m conductor.Message) {
	if len(p.turns) > 0 && p.turns[len(p.turns)-1].User != nil {
		return
	}
	o, ok := decode(m.Content).(object)
	if !ok {
		return
	}
	if id := stringField(o, "userMessageId"); id != "" {
		p.turns = append(p.turns, &Turn{User: &UserMessage{MessageID: id, At: m.ReceivedAt, Unread: true}})
	}
}

func bySessionIndex(messages []conductor.Message) []conductor.Message {
	ordered := append([]conductor.Message(nil), messages...)
	sort.SliceStable(ordered, func(a, b int) bool { return ordered[a].SessionIndex < ordered[b].SessionIndex })
	return ordered
}

type parser struct {
	turns []*Turn
}

func (p *parser) current() *Turn {
	if len(p.turns) == 0 {
		p.turns = append(p.turns, &Turn{})
	}
	return p.turns[len(p.turns)-1]
}

func (p *parser) upsert(e Entry) {
	t := p.current()
	for i := range t.Entries {
		if t.Entries[i].ID == e.ID {
			t.Entries[i] = e
			return
		}
	}
	t.Entries = append(t.Entries, e)
}

func (p *parser) findTool(id string) *Entry {
	for i := len(p.turns) - 1; i >= 0; i-- {
		for j := range p.turns[i].Entries {
			e := &p.turns[i].Entries[j]
			if e.Kind == Tool && e.ID == id {
				return e
			}
		}
	}
	return nil
}

func (p *parser) completeTool(id, output string, images []Image, answers map[string]string, failed bool, at string) {
	e := p.findTool(id)
	if e == nil {
		return
	}
	if output != "" {
		e.Output = output
	}
	e.Images = images
	e.Answers = answers
	e.Failed = failed
	e.Done = true
	e.CompletedAt = at
}

func (p *parser) endTurn(at, failure string) {
	p.current().Ended = &Ended{At: at, Failure: failure}
}

func decode(raw json.RawMessage) any {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return nil
	}
	return parseMaybeJSON(v)
}

func parseMaybeJSON(v any) any {
	s, ok := v.(string)
	if !ok {
		return v
	}
	trimmed := strings.TrimSpace(s)
	if !strings.HasPrefix(trimmed, "{") && !strings.HasPrefix(trimmed, "[") {
		return v
	}
	var parsed any
	if json.Unmarshal([]byte(trimmed), &parsed) != nil {
		return v
	}
	return parsed
}

func stringField(o object, keys ...string) string {
	for _, k := range keys {
		if s, ok := o[k].(string); ok && strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}

// textOf reads text from a string, a list of `{type: "text", text}` blocks, or a nested `content`.
func textOf(v any) string {
	switch value := v.(type) {
	case string:
		return value
	case []any:
		var parts []string
		for _, part := range value {
			if text := textOf(part); text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, "\n")
	case object:
		if text, ok := value["text"].(string); ok {
			return text
		}
		if content, ok := value["content"]; ok {
			return textOf(content)
		}
	}
	return ""
}

var userType = regexp.MustCompile(`(?i)^user`)

// Prompt reads one message as a prompt; nil when it is anything else.
func Prompt(m conductor.Message) *UserMessage { return promptOf(m) }

func promptOf(m conductor.Message) *UserMessage {
	if !userType.MatchString(m.Type) && m.Type != "human" {
		return nil
	}
	content := decode(m.Content)
	if s, ok := content.(string); ok {
		return &UserMessage{MessageID: m.ID, Text: s, At: m.ReceivedAt}
	}
	o, ok := content.(object)
	// Claude's tool results are "user" SDK messages; they are agent output.
	if !ok {
		return nil
	}
	if _, raw := o["rawPayload"]; raw {
		return nil
	}
	text := stringField(o, "text", "message", "prompt")
	if text == "" {
		text = textOf(o["content"])
	}
	if text == "" {
		if inner, ok := o["message"].(object); ok {
			text = textOf(inner)
		}
	}
	attachments := attachmentsOf(o["attachments"])
	if text == "" && len(attachments) == 0 {
		return nil
	}
	id := stringField(o, "id", "messageId")
	if id == "" {
		id = m.ID
	}
	return &UserMessage{MessageID: id, Text: text, At: m.ReceivedAt, Attachments: attachments}
}

// attachmentsOf reads a prompt's files. Conductor gives only each file's id and where it put
// the file in the workspace, `.context/attachments/assets/<id>/<file name>`, so the type comes
// from the name and the size is unknown.
func attachmentsOf(v any) []Attachment {
	list, _ := v.([]any)
	var out []Attachment
	for _, item := range list {
		o, ok := item.(object)
		if !ok {
			continue
		}
		id := stringField(o, "assetId")
		if id == "" {
			continue
		}
		name := path.Base(stringField(o, "relativePath"))
		if name == "." || name == "/" {
			name = ""
		}
		// Without parameters such as charset.
		mimeType, _, _ := strings.Cut(mime.TypeByExtension(path.Ext(name)), ";")
		out = append(out, Attachment{ID: id, Name: name, MimeType: mimeType})
	}
	return out
}

// imagesOf reads the base64 images in a Claude tool result's content.
func imagesOf(content any) []Image {
	blocks, _ := content.([]any)
	var out []Image
	for _, raw := range blocks {
		block, _ := raw.(object)
		source, _ := block["source"].(object)
		if block["type"] != "image" || source["type"] != "base64" {
			continue
		}
		mimeType, data := stringField(source, "media_type"), stringField(source, "data")
		if strings.HasPrefix(mimeType, "image/") && data != "" {
			out = append(out, Image{MimeType: mimeType, Data: data})
		}
	}
	return out
}

// answersOf reads the answers to AskUserQuestion from the tool result Claude records with it.
func answersOf(payload object) map[string]string {
	result, _ := payload["tool_use_result"].(object)
	given, _ := result["answers"].(object)
	if len(given) == 0 {
		return nil
	}
	out := map[string]string{}
	for question, answer := range given {
		if s, ok := answer.(string); ok {
			out[question] = s
		}
	}
	return out
}

func rawPayloadOf(m conductor.Message) any {
	content := decode(m.Content)
	if o, ok := content.(object); ok {
		if raw, ok := o["rawPayload"]; ok {
			return parseMaybeJSON(raw)
		}
	}
	return content
}

var nonProseType = regexp.MustCompile(`(?i)tool|reasoning|system`)

func (p *parser) applyAgentMessage(m conductor.Message, payload any) {
	if o, ok := payload.(object); ok {
		if p.applyClaude(o, m) || p.applyCodex(o, m) {
			return
		}
	}
	// Reasoning and tool rows from unknown agents carry no prose worth showing.
	if nonProseType.MatchString(m.Type) {
		return
	}
	source := payload
	if o, ok := payload.(object); ok {
		if inner, ok := o["message"]; ok {
			source = inner
		}
	}
	if text := textOf(source); strings.TrimSpace(text) != "" {
		p.upsert(Entry{Kind: Assistant, ID: m.ID, Text: text, At: m.ReceivedAt})
	}
}

// applyClaude reads Claude Agent SDK messages: assistant, user (tool results), result, system.
func (p *parser) applyClaude(payload object, m conductor.Message) bool {
	kind, _ := payload["type"].(string)
	at := m.ReceivedAt
	// Subagent output: its parent Agent tool row already shows, and its result carries the answer.
	if parent, _ := payload["parent_tool_use_id"].(string); parent != "" {
		return true
	}
	message, hasMessage := payload["message"].(object)
	switch {
	case kind == "assistant" && hasMessage:
		blocks, _ := message["content"].([]any)
		for i, raw := range blocks {
			block, ok := raw.(object)
			if !ok {
				continue
			}
			id := m.ID + ":" + strconv.Itoa(i)
			switch block["type"] {
			case "text":
				if text, _ := block["text"].(string); strings.TrimSpace(text) != "" {
					p.upsert(Entry{Kind: Assistant, ID: id, Text: text, At: at})
				}
			case "thinking":
				if text, _ := block["thinking"].(string); strings.TrimSpace(text) != "" {
					p.upsert(Entry{Kind: Reasoning, ID: id, Text: text, At: at})
				}
			case "tool_use":
				toolID, _ := block["id"].(string)
				if toolID == "" {
					toolID = id
				}
				name, _ := block["name"].(string)
				if name == "" {
					name = "Tool"
				}
				p.upsert(Entry{Kind: Tool, ID: toolID, Name: name, Input: block["input"], At: at})
			}
		}
		return true
	case kind == "user" && hasMessage:
		blocks, _ := message["content"].([]any)
		for _, raw := range blocks {
			block, ok := raw.(object)
			if !ok || block["type"] != "tool_result" {
				continue
			}
			toolID, _ := block["tool_use_id"].(string)
			if toolID == "" {
				continue
			}
			isError, _ := block["is_error"].(bool)
			p.completeTool(toolID, textOf(block["content"]), imagesOf(block["content"]), answersOf(payload), isError, at)
		}
		return true
	case kind == "result":
		subtype, _ := payload["subtype"].(string)
		isError, _ := payload["is_error"].(bool)
		failure := ""
		if isError || strings.HasPrefix(subtype, "error") {
			failure = stringField(payload, "result", "error")
			if errs, ok := payload["errors"].([]any); ok && failure == "" && len(errs) > 0 {
				parts := make([]string, len(errs))
				for i, e := range errs {
					parts[i] = textOf(e)
				}
				failure = strings.Join(parts, "; ")
			}
			if failure == "" {
				failure = "The agent's turn failed."
			}
		}
		p.endTurn(at, failure)
		return true
	}
	// Conductor reports the session idle once a turn is over, which also ends a cancelled turn
	// that never got a result.
	if kind == "system" && payload["subtype"] == "session_state_changed" && payload["state"] == "idle" {
		if t := p.current(); t.Ended == nil {
			p.endTurn(at, "")
		}
		return true
	}
	// An agent can start a turn of its own, such as when background work it left running
	// finishes. Conductor files that under the last prompt, so the prompt's turn runs again.
	if kind == "system" && payload["subtype"] == "session_state_changed" && payload["state"] == "running" {
		p.current().Ended = nil
		return true
	}
	return kind == "system" || kind == "stream_event"
}

var codexToolNames = map[string]string{
	"command_execution": "Bash",
	"commandExecution":  "Bash",
	"file_change":       "Edit",
	"fileChange":        "Edit",
	"web_search":        "WebSearch",
	"webSearch":         "WebSearch",
	"mcp_tool_call":     "MCP",
	"mcpToolCall":       "MCP",
	"todo_list":         "TodoWrite",
}

var (
	codexItemPhase     = regexp.MustCompile(`item[./](started|updated|completed)$`)
	codexTurnCompleted = regexp.MustCompile(`^turn[./]completed$`)
	codexTurnFailed    = regexp.MustCompile(`^turn[./]failed$`)
	codexLifecycle     = regexp.MustCompile(`^(thread|turn)[./]`)
)

// applyCodex reads Codex events from `codex exec --json` (`item.completed`, `turn.failed`, ...)
// or the app-server protocol (`item/completed` with `params.item`), optionally wrapped in
// `{event}`.
func (p *parser) applyCodex(payload object, m conductor.Message) bool {
	event := payload
	if inner, ok := payload["event"].(object); ok {
		event = inner
	}
	params := event
	if inner, ok := event["params"].(object); ok {
		params = inner
	}
	kind := stringField(event, "type", "method")
	if kind == "" {
		return false
	}
	if phase := codexItemPhase.FindStringSubmatch(kind); phase != nil {
		if item, ok := params["item"].(object); ok {
			p.applyCodexItem(item, phase[1], m)
			return true
		}
	}
	if codexTurnCompleted.MatchString(kind) {
		p.endTurn(m.ReceivedAt, "")
		return true
	}
	if codexTurnFailed.MatchString(kind) {
		failure := "The agent's turn failed."
		if e, ok := params["error"].(object); ok {
			if message := stringField(e, "message"); message != "" {
				failure = message
			}
		}
		p.endTurn(m.ReceivedAt, failure)
		return true
	}
	// Top-level errors are transient notices such as "Reconnecting... 1/5"; a real failure
	// ends the turn with turn.failed.
	return kind == "error" || codexLifecycle.MatchString(kind)
}

func (p *parser) applyCodexItem(item object, phase string, m conductor.Message) {
	at := m.ReceivedAt
	itemType, _ := item["type"].(string)
	id := m.ID + ":item"
	if itemID, ok := item["id"].(string); ok {
		id = "codex:" + itemID
	}
	firstOf := func(keys ...string) any {
		for _, k := range keys {
			if v, ok := item[k]; ok && v != nil {
				return v
			}
		}
		return nil
	}
	switch itemType {
	case "agent_message", "agentMessage":
		if text := textOf(firstOf("text", "content")); strings.TrimSpace(text) != "" {
			p.upsert(Entry{Kind: Assistant, ID: id, Text: text, At: at})
		}
		return
	case "reasoning":
		if text := textOf(firstOf("text", "summary", "content")); strings.TrimSpace(text) != "" {
			p.upsert(Entry{Kind: Reasoning, ID: id, Text: text, At: at})
		}
		return
	case "error":
		if text := stringField(item, "message", "text"); text != "" {
			p.upsert(Entry{Kind: Error, ID: id, Text: text, At: at})
		}
		return
	}
	name, ok := codexToolNames[itemType]
	if !ok {
		return
	}
	status, _ := item["status"].(string)
	done := phase == "completed" || status == "completed" || status == "failed" || status == "declined"
	failed := status == "failed"
	if code, ok := firstOf("exit_code", "exitCode").(float64); ok && code != 0 {
		failed = true
	}
	existing := p.findTool(id)
	if strings.HasPrefix(itemType, "mcp") {
		server, tool := stringField(item, "server"), stringField(item, "tool")
		switch {
		case server != "" && tool != "":
			// Named like Claude's MCP tools.
			name = "mcp__" + server + "__" + tool
		case tool != "":
			name = tool
		}
	}
	var input any
	switch name {
	case "Bash":
		input = object{"command": stringField(item, "command")}
	case "WebSearch":
		input = object{"query": stringField(item, "query")}
	case "Edit":
		changes := item["changes"]
		if changes == nil {
			changes = []any{}
		}
		input = object{"changes": changes}
	default:
		input = firstOf("arguments", "items")
		if input == nil {
			input = item
		}
	}
	entry := Entry{
		Kind:   Tool,
		ID:     id,
		Name:   name,
		Input:  input,
		Output: stringField(item, "aggregated_output", "aggregatedOutput", "output"),
		Failed: failed,
		Done:   done,
		At:     at,
	}
	if existing != nil {
		entry.At = existing.At
		if entry.Output == "" {
			entry.Output = existing.Output
		}
	}
	if done {
		entry.CompletedAt = at
	}
	p.upsert(entry)
}

// BackgroundTask is work an agent left running between turns, such as a command it put in the
// background. Conductor shows a session with some as still working.
type BackgroundTask struct {
	ID string
	// "command" for a shell command, "background_task" for anything else.
	Kind        string
	Description string
}

// backgroundTasksOf reads a Claude report of its background work; ok when the payload is one.
// Claude reports the whole list each time it changes.
func backgroundTasksOf(payload any) (tasks []BackgroundTask, ok bool) {
	o, isObject := payload.(object)
	if !isObject || o["type"] != "system" || o["subtype"] != "background_tasks_changed" {
		return nil, false
	}
	listed, _ := o["tasks"].([]any)
	for _, raw := range listed {
		task, isTask := raw.(object)
		id := stringField(task, "task_id")
		if !isTask || id == "" {
			continue
		}
		kind := "background_task"
		if task["task_type"] == "local_bash" {
			kind = "command"
		}
		tasks = append(tasks, BackgroundTask{ID: id, Kind: kind, Description: stringField(task, "description")})
	}
	return tasks, true
}
