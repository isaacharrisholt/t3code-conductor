package conductor_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/fakeconductor"
)

// Transcripts of every length read the same whole as page by page, and their end is the last
// page and the one before.
func TestReadingTranscripts(t *testing.T) {
	fake := fakeconductor.New()
	server := httptest.NewServer(fake)
	defer server.Close()
	client := conductor.NewClient(server.URL, "test-key")
	fake.AddProject("p1", "Project", "git@example.com:p.git")
	fake.AddWorkspace("ws-1", "p1", "Workspace")
	ctx := context.Background()
	// The fake writes 12 messages a turn, so 25 turns fill three pages exactly, and 300 take
	// more pages than are read at once.
	for _, turns := range []int{0, 1, 24, 25, 26, 50, 300, 700} {
		id := fmt.Sprintf("sess-%d", turns)
		var prompts []string
		for i := range turns {
			prompts = append(prompts, fmt.Sprintf("Step %d", i))
		}
		fake.AddSession(id, "ws-1", id, prompts...)

		// The whole transcript, read many pages at once.
		want, err := client.ListMessages(ctx, id, "")
		if err != nil {
			t.Fatal(err)
		}
		// The same, read by cursor from the first message.
		if len(want) > 0 {
			rest, err := client.ListMessages(ctx, id, want[0].ID)
			if err != nil {
				t.Fatal(err)
			}
			if got := append(want[:1:1], rest...); !reflect.DeepEqual(got, want) {
				t.Fatalf("%d turns: a whole read and a read by cursor differ (%d and %d messages)", turns, len(want), len(got))
			}
		}

		latest, err := client.ListLatestMessages(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		start := 0
		if lastPage := (len(want) - 1) / 100; lastPage > 0 {
			start = (lastPage - 1) * 100
		}
		if len(want) == 0 {
			if len(latest) != 0 {
				t.Fatalf("an empty transcript ends with %d messages", len(latest))
			}
			continue
		}
		if !reflect.DeepEqual(latest, want[start:]) {
			t.Fatalf("%d turns, %d messages: the end read %d messages, want the last %d", turns, len(want), len(latest), len(want)-start)
		}
	}
}
