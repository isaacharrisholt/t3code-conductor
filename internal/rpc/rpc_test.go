package rpc

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// A closed socket must end its calls, including streams that only wait, or every reconnect
// leaks them.
func TestClosedSocketEndsItsStreams(t *testing.T) {
	served := make(chan struct{})
	streamEnded := make(chan struct{})
	group := &Group{
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Streams: map[string]Stream{
			"waits": func(ctx context.Context, _ json.RawMessage, emit func(...any) error) error {
				defer close(streamEnded)
				if err := emit(map[string]string{"ready": "yes"}); err != nil {
					return err
				}
				<-ctx.Done()
				return nil
			},
		},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		_ = group.Serve(r.Context(), ws)
		ws.CloseNow()
		close(served)
	}))
	defer server.Close()

	ws, _, err := websocket.Dial(context.Background(), strings.Replace(server.URL, "http", "ws", 1), nil)
	if err != nil {
		t.Fatal(err)
	}
	request := `{"_tag":"Request","id":1,"tag":"waits","payload":{},"headers":[]}`
	if err := ws.Write(context.Background(), websocket.MessageText, []byte(request)); err != nil {
		t.Fatal(err)
	}
	if _, frame, err := ws.Read(context.Background()); err != nil || !strings.Contains(string(frame), `"requestId":1`) {
		t.Fatalf("first chunk = %s, %v", frame, err)
	}
	ws.CloseNow()

	for name, done := range map[string]chan struct{}{"stream": streamEnded, "connection": served} {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("the %s outlived its socket", name)
		}
	}
}
