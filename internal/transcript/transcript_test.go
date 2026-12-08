package transcript

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
)

type builder struct{ n int }

func (b *builder) msg(kind string, content any) conductor.Message {
	b.n++
	raw, _ := json.Marshal(content)
	return conductor.Message{
		ID:           fmt.Sprintf("m%d", b.n),
		SessionID:    "s1",
		SessionIndex: b.n,
		Type:         kind,
		Content:      raw,
		ReceivedAt:   fmt.Sprintf("2026-10-21T10:00:%02d.000Z", b.n),
	}
}

func (b *builder) agent(raw any) conductor.Message {
	return b.msg("agent", map[string]any{"rawPayload": raw})
}

func kinds(entries []Entry) []Kind {
	out := make([]Kind, len(entries))
	for i, e := range entries {
		out[i] = e.Kind
	}
	return out
}

func TestClaudeTurn(t *testing.T) {
	b := &builder{}
	turns := Parse([]conductor.Message{
		b.msg("userMessage", map[string]any{"id": "t3-message-1", "text": "Fix the build"}),
		b.agent(map[string]any{"type": "assistant", "message": map[string]any{"content": []any{
			map[string]any{"type": "thinking", "thinking": "Check the logs first."},
			map[string]any{"type": "tool_use", "id": "tool-1", "name": "Bash", "input": map[string]any{"command": "make"}},
		}}}),
		b.agent(map[string]any{"type": "user", "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_result", "tool_use_id": "tool-1", "content": []any{map[string]any{"type": "text", "text": "ok"}}},
		}}}),
		b.agent(map[string]any{"type": "assistant", "message": map[string]any{"content": []any{map[string]any{"type": "text", "text": "Fixed."}}}}),
		b.agent(map[string]any{"type": "result", "subtype": "success", "is_error": false}),
	})
	if len(turns) != 1 {
		t.Fatalf("turns = %d", len(turns))
	}
	turn := turns[0]
	if turn.User.MessageID != "t3-message-1" || turn.User.Text != "Fix the build" {
		t.Fatalf("user = %+v", turn.User)
	}
	if turn.Ended == nil || turn.Ended.Failure != "" {
		t.Fatalf("ended = %+v", turn.Ended)
	}
	if got := fmt.Sprint(kinds(turn.Entries)); got != "[reasoning tool assistant]" {
		t.Fatalf("kinds = %s", got)
	}
	tool := turn.Entries[1]
	if tool.Name != "Bash" || tool.Output != "ok" || !tool.Done || tool.Failed {
		t.Fatalf("tool = %+v", tool)
	}
}

// A screenshot Claude reads comes back as an image in the tool result, and an answered question
// carries its answers beside the result's text.
func TestToolResultImagesAndAnswers(t *testing.T) {
	b := &builder{}
	question := "Which fix?"
	turns := Parse([]conductor.Message{
		b.msg("userMessage", map[string]any{"id": "p1", "message": "Check the page"}),
		b.agent(map[string]any{"type": "assistant", "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_use", "id": "read-1", "name": "Read", "input": map[string]any{"file_path": "/tmp/shot.png"}},
			map[string]any{"type": "tool_use", "id": "ask-1", "name": "AskUserQuestion", "input": map[string]any{"questions": []any{}}},
		}}}),
		b.agent(map[string]any{"type": "user", "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_result", "tool_use_id": "read-1", "content": []any{
				map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}},
				map[string]any{"type": "image", "source": map[string]any{"type": "url", "url": "https://example.com/x.png"}},
			}},
		}}}),
		b.agent(map[string]any{"type": "user", "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_result", "tool_use_id": "ask-1", "content": `The user answered: "Which fix?"="The small one".`},
		}}, "tool_use_result": map[string]any{"questions": []any{}, "answers": map[string]any{question: "The small one"}}}),
	})
	read, ask := turns[0].Entries[0], turns[0].Entries[1]
	if want := []Image{{MimeType: "image/png", Data: "iVBORw0KGgo="}}; !reflect.DeepEqual(read.Images, want) || read.Output != "" {
		t.Fatalf("read = %+v", read)
	}
	if !ask.Done || ask.Answers[question] != "The small one" || ask.Images != nil {
		t.Fatalf("ask = %+v", ask)
	}
}

func TestJSONEncodedPayloadsAndFailedClaudeTurn(t *testing.T) {
	b := &builder{}
	turns := Parse([]conductor.Message{
		b.msg("userMessage", `{"id":"p1","message":"Deploy"}`),
		b.msg("agent", map[string]any{"rawPayload": `{"type":"result","subtype":"error_during_execution","errors":["Out of credits"]}`}),
	})
	if turns[0].User.Text != "Deploy" || turns[0].Ended.Failure != "Out of credits" {
		t.Fatalf("turn = %+v ended = %+v", turns[0].User, turns[0].Ended)
	}
}

func TestCodexItemsMergeAndTurnCompletes(t *testing.T) {
	b := &builder{}
	turns := Parse([]conductor.Message{
		b.msg("userMessage", map[string]any{"id": "p1", "text": "Run tests"}),
		b.agent(map[string]any{"event": map[string]any{"type": "item.started", "item": map[string]any{
			"id": "c1", "type": "command_execution", "command": "go test", "status": "in_progress"}}}),
		b.agent(map[string]any{"event": map[string]any{"type": "item.completed", "item": map[string]any{
			"id": "c1", "type": "command_execution", "command": "go test", "aggregated_output": "1 failed", "exit_code": 1, "status": "completed"}}}),
		b.agent(map[string]any{"event": map[string]any{"type": "item.completed", "item": map[string]any{
			"id": "a1", "type": "agent_message", "text": "One test fails."}}}),
		b.agent(map[string]any{"event": map[string]any{"type": "turn.completed"}}),
	})
	entries := turns[0].Entries
	if len(entries) != 2 {
		t.Fatalf("entries = %+v", entries)
	}
	if e := entries[0]; e.Name != "Bash" || e.Output != "1 failed" || !e.Failed || !e.Done || e.At != "2026-10-21T10:00:02.000Z" {
		t.Fatalf("tool = %+v", e)
	}
	if e := entries[1]; e.Kind != Assistant || e.Text != "One test fails." {
		t.Fatalf("assistant = %+v", e)
	}
	if turns[0].Ended == nil || turns[0].Ended.Failure != "" {
		t.Fatalf("ended = %+v", turns[0].Ended)
	}
}

func TestSubagentOutputStaysInsideItsAgentTool(t *testing.T) {
	b := &builder{}
	turns := Parse([]conductor.Message{
		b.msg("userMessage", map[string]any{"id": "p1", "text": "Research it"}),
		b.agent(map[string]any{"type": "assistant", "parent_tool_use_id": nil, "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_use", "id": "agent-1", "name": "Agent", "input": map[string]any{"prompt": "Look"}}}}}),
		b.agent(map[string]any{"type": "assistant", "parent_tool_use_id": "agent-1", "message": map[string]any{"content": []any{
			map[string]any{"type": "text", "text": "Looking around."}}}}),
		b.agent(map[string]any{"type": "user", "parent_tool_use_id": nil, "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_result", "tool_use_id": "agent-1", "content": "Found"}}}}),
	})
	entries := turns[0].Entries
	if len(entries) != 1 || entries[0].ID != "agent-1" || entries[0].Output != "Found" || !entries[0].Done {
		t.Fatalf("entries = %+v", entries)
	}
}

func TestCodexMCPNamesAndTransientErrors(t *testing.T) {
	b := &builder{}
	turns := Parse([]conductor.Message{
		b.msg("userMessage", map[string]any{"id": "p1", "text": "Look it up"}),
		b.agent(map[string]any{"type": "error", "message": "Reconnecting... 1/5"}),
		b.agent(map[string]any{"event": map[string]any{"type": "item.completed", "item": map[string]any{
			"id": "c1", "type": "mcp_tool_call", "server": "linear", "tool": "get_issue", "arguments": map[string]any{"id": "LIN-1"}, "status": "completed"}}}),
		b.agent(map[string]any{"event": map[string]any{"type": "turn.completed"}}),
	})
	entries := turns[0].Entries
	if len(entries) != 1 || entries[0].Name != "mcp__linear__get_issue" || !entries[0].Done {
		t.Fatalf("entries = %+v", entries)
	}
}

func TestToolResultTypedAsUserIsNotAPrompt(t *testing.T) {
	b := &builder{}
	turns := Parse([]conductor.Message{
		b.msg("userMessage", map[string]any{"id": "p1", "text": "Run it"}),
		b.agent(map[string]any{"type": "assistant", "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_use", "id": "tool-2", "name": "Bash", "input": map[string]any{}}}}}),
		// Conductor may type a wrapped Claude tool result as a user message.
		b.msg("user", map[string]any{"rawPayload": map[string]any{"type": "user", "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_result", "tool_use_id": "tool-2", "content": "ok"}}}}}),
	})
	if len(turns) != 1 || len(turns[0].Entries) != 1 || turns[0].Entries[0].Output != "ok" {
		t.Fatalf("turns = %+v", turns)
	}
}

func TestOutputBeforeAnyPrompt(t *testing.T) {
	b := &builder{}
	turns := Parse([]conductor.Message{
		b.agent(map[string]any{"type": "assistant", "message": map[string]any{"content": []any{map[string]any{"type": "text", "text": "Workspace ready."}}}}),
		b.msg("system", map[string]any{"kind": "checkpoint"}),
		b.msg("userMessage", map[string]any{"id": "p1", "text": "Hi"}),
	})
	if len(turns) != 2 || turns[0].User != nil || turns[0].Entries[0].Text != "Workspace ready." || turns[1].User.Text != "Hi" {
		t.Fatalf("turns = %+v", turns)
	}
}

func TestPromptAttachments(t *testing.T) {
	b := &builder{}
	turns := Parse([]conductor.Message{
		b.msg("userMessage", map[string]any{"id": "p1", "message": "What is this?", "attachments": []any{
			map[string]any{"assetId": "a1", "relativePath": ".context/attachments/assets/a1/Shot.PNG"},
			map[string]any{"assetId": "a2", "relativePath": ".context/attachments/assets/a2/Pay run"},
			map[string]any{"assetId": "a3"},
			map[string]any{"relativePath": ".context/attachments/assets/no-id/x.png"},
		}}),
	})
	got := turns[0].User.Attachments
	want := []Attachment{{ID: "a1", Name: "Shot.PNG", MimeType: "image/png"}, {ID: "a2", Name: "Pay run"}, {ID: "a3"}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("attachments = %+v, want %+v", got, want)
	}
}

func TestTurnsTheAgentStartsItself(t *testing.T) {
	b := &builder{}
	state := func(s string) conductor.Message {
		return b.agent(map[string]any{"type": "system", "subtype": "session_state_changed", "state": s})
	}
	messages := []conductor.Message{
		b.msg("userMessage", map[string]any{"id": "p1", "message": "Watch the lanes"}),
		state("running"),
		b.agent(map[string]any{"type": "result", "subtype": "success"}),
		state("idle"),
		b.agent(map[string]any{"type": "system", "subtype": "background_tasks_changed", "tasks": []any{
			map[string]any{"task_id": "t1", "task_type": "local_bash", "description": "Heartbeat"},
		}}),
		// Woken by its background work, with no prompt.
		state("running"),
	}
	turns := Parse(messages)
	if len(turns) != 1 || turns[0].Ended != nil {
		t.Fatalf("turns = %+v, want the prompt's turn running again", turns)
	}
	if got := backgroundOf(messages); len(got) != 1 || got[0] != (BackgroundTask{ID: "t1", Kind: "command", Description: "Heartbeat"}) {
		t.Fatalf("background = %+v", got)
	}
	messages = append(messages,
		b.agent(map[string]any{"type": "system", "subtype": "background_tasks_changed", "tasks": []any{}}),
		b.agent(map[string]any{"type": "result", "subtype": "success"}),
	)
	if turns := Parse(messages); turns[0].Ended == nil {
		t.Fatal("the woken turn never ended")
	}
	if got := backgroundOf(messages); len(got) != 0 {
		t.Fatalf("background = %+v, want none", got)
	}
}

func backgroundOf(messages []conductor.Message) []BackgroundTask {
	r := &Reader{}
	r.Read(messages)
	return r.Background()
}

// A transcript read as it grows reads as it does whole.
func TestReadingATranscriptAsItGrows(t *testing.T) {
	b := &builder{}
	tool := func(id string) conductor.Message {
		return b.agent(map[string]any{"type": "assistant", "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_use", "id": id, "name": "Bash", "input": map[string]any{"command": "ls"}},
		}}})
	}
	result := func(id string) conductor.Message {
		return b.agent(map[string]any{"type": "user", "message": map[string]any{"content": []any{
			map[string]any{"type": "tool_result", "tool_use_id": id, "content": "done"},
		}}})
	}
	messages := []conductor.Message{
		b.msg("userMessage", map[string]any{"id": "p1", "message": "First"}),
		tool("a"),
		b.agent(map[string]any{"type": "system", "subtype": "background_tasks_changed", "tasks": []any{
			map[string]any{"task_id": "t1", "task_type": "local_bash", "description": "Heartbeat"},
		}}),
		b.agent(map[string]any{"type": "result", "subtype": "success"}),
		b.msg("userMessage", map[string]any{"id": "p2", "message": "Second"}),
		tool("b"),
		// The first turn's tool reports back late.
		result("a"),
		result("b"),
		b.agent(map[string]any{"type": "result", "subtype": "success"}),
	}
	r := &Reader{}
	var early []Turn
	for i, m := range messages {
		if !r.Read([]conductor.Message{m}) {
			t.Fatalf("message %d read as out of order", i)
		}
		if i == 1 {
			early = r.Turns()
		}
	}
	if !reflect.DeepEqual(r.Turns(), Parse(messages)) || !reflect.DeepEqual(r.Background(), backgroundOf(messages)) {
		t.Fatalf("read as it grew: %+v\nread whole: %+v", r.Turns(), Parse(messages))
	}
	if early[0].Entries[0].Done {
		t.Fatal("turns read earlier changed with later reads")
	}
	if r.Read(messages[:1]) {
		t.Fatal("read a message from before the end already read")
	}
}

func TestTheEndOfATranscriptNamesItsPrompt(t *testing.T) {
	b := &builder{}
	turns := Parse([]conductor.Message{
		b.msg("agent", map[string]any{"userMessageId": "p9", "rawPayload": map[string]any{
			"type": "assistant", "message": map[string]any{"content": []any{map[string]any{"type": "text", "text": "Still going"}}},
		}}),
	})
	if len(turns) != 1 || turns[0].User == nil || turns[0].User.MessageID != "p9" || !turns[0].User.Unread {
		t.Fatalf("turns = %+v", turns)
	}
}
