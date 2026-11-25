package gateway

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
)

// Clients key the timeline by run and item ids, so a prompt id Conductor holds twice must not
// produce the same ids twice.
func TestRepeatedPromptIDsGetDistinctRuns(t *testing.T) {
	var messages []conductor.Message
	for i := range 2 {
		content, _ := json.Marshal(map[string]string{"id": "same", "text": "Again"})
		messages = append(messages, conductor.Message{ID: fmt.Sprint(i), SessionIndex: i, Type: "userMessage", Content: content, ReceivedAt: epoch})
	}
	th := &Thread{Session: conductor.Session{ID: "s"}, Workspace: conductor.Workspace{ID: "w"}, Messages: messages}
	p := th.Projection("p")
	ids := map[string]bool{}
	for _, item := range p.TurnItems {
		if ids[item.ID] {
			t.Fatalf("turn item %s appears twice", item.ID)
		}
		ids[item.ID] = true
	}
	if len(p.Runs) != 2 || p.Runs[0].ID == p.Runs[1].ID {
		t.Fatalf("runs = %+v", p.Runs)
	}
}
