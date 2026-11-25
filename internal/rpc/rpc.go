// Package rpc serves Effect RPC's JSON protocol over a WebSocket, the transport T3 Code's
// clients speak on /ws.
//
// Client frames: Request, Ack, Interrupt, Ping, Eof. Server frames: Chunk (stream values),
// Exit (a call's result), Defect, Pong. A frame holds one message or an array of them.
package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/coder/websocket"
)

// Unary answers one value.
type Unary func(ctx context.Context, payload json.RawMessage) (any, error)

// Stream emits values until it returns or ctx ends. Returning nil completes the stream.
type Stream func(ctx context.Context, payload json.RawMessage, emit func(values ...any) error) error

// Failure is a typed error the method's error schema declares, sent as a `Fail` cause.
// Any other error is sent as a defect.
type Failure struct {
	Value any
}

func (f *Failure) Error() string { return fmt.Sprintf("rpc failure: %v", f.Value) }

func Fail(value any) error { return &Failure{Value: value} }

// Group holds a connection's handlers. Methods the group does not handle still answer, since a
// client treats an unknown method as fatal: a stream stays open and silent, a call dies.
type Group struct {
	Unary   map[string]Unary
	Streams map[string]Stream
	// Every method in the client's group, to tell an unhandled stream from an unhandled call.
	StreamMethods map[string]bool
	Log           *slog.Logger
}

type inbound struct {
	Tag     string          `json:"_tag"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"tag"`
	Payload json.RawMessage `json:"payload"`
	// Interrupt and Ack name the request they are about.
	RequestID json.RawMessage `json:"requestId"`
}

type conn struct {
	group *Group
	ws    *websocket.Conn
	ctx   context.Context

	writeMu sync.Mutex
	mu      sync.Mutex
	calls   map[string]context.CancelFunc
	wg      sync.WaitGroup
}

// Serve runs the protocol until the socket closes or ctx ends.
func (g *Group) Serve(ctx context.Context, ws *websocket.Conn) error {
	ctx, cancel := context.WithCancel(ctx)
	c := &conn{group: g, ws: ws, ctx: ctx, calls: map[string]context.CancelFunc{}}
	// The socket is gone: end every call, then wait for them.
	defer func() {
		cancel()
		c.wg.Wait()
	}()
	for {
		_, data, err := ws.Read(ctx)
		if err != nil {
			return err
		}
		messages, err := decodeFrame(data)
		if err != nil {
			g.Log.Warn("unreadable frame", "error", err)
			continue
		}
		for _, m := range messages {
			if done := c.handle(m); done {
				return nil
			}
		}
	}
}

func decodeFrame(data []byte) ([]inbound, error) {
	if len(data) > 0 && data[0] == '[' {
		var many []inbound
		err := json.Unmarshal(data, &many)
		return many, err
	}
	var one inbound
	err := json.Unmarshal(data, &one)
	return []inbound{one}, err
}

func (c *conn) handle(m inbound) (done bool) {
	switch m.Tag {
	case "Ping":
		c.write(map[string]string{"_tag": "Pong"})
	case "Eof":
		return true
	case "Interrupt":
		c.mu.Lock()
		cancel := c.calls[string(m.RequestID)]
		c.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	case "Ack":
		// Chunks are sent without waiting for acknowledgements.
	case "Request":
		c.start(m)
	}
	return false
}

func (c *conn) start(m inbound) {
	key := string(m.ID)
	ctx, cancel := context.WithCancel(c.ctx)
	c.mu.Lock()
	c.calls[key] = cancel
	c.mu.Unlock()
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer func() {
			c.mu.Lock()
			delete(c.calls, key)
			c.mu.Unlock()
			cancel()
		}()
		exit := c.run(ctx, m)
		if c.ctx.Err() != nil {
			return
		}
		c.write(map[string]any{"_tag": "Exit", "requestId": m.ID, "exit": exit})
	}()
}

func (c *conn) run(ctx context.Context, m inbound) (exit any) {
	defer func() {
		if r := recover(); r != nil {
			c.group.Log.Error("handler panicked", "method", m.Method, "panic", r)
			exit = die(fmt.Sprintf("%s failed: %v", m.Method, r))
		}
	}()
	if handler, ok := c.group.Unary[m.Method]; ok {
		value, err := handler(ctx, m.Payload)
		if err != nil {
			return c.failure(ctx, m.Method, err)
		}
		return map[string]any{"_tag": "Success", "value": value}
	}
	stream, ok := c.group.Streams[m.Method]
	if !ok {
		isStream, known := c.group.StreamMethods[m.Method]
		// A client newer than every pinned contract may subscribe to something new. A silent
		// stream is harmless; a defect would end its durable subscription for good.
		if isStream || (!known && strings.Contains(strings.ToLower(m.Method), "subscribe")) {
			stream = silent
		}
		reportUnhandled(c.group.Log, m.Method, known, stream != nil)
	}
	if stream == nil {
		return die(fmt.Sprintf("Conductor does not support %s.", m.Method))
	}
	emit := func(values ...any) error {
		if len(values) == 0 {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := c.write(map[string]any{"_tag": "Chunk", "requestId": m.ID, "values": values}); err != nil {
			return errClientGone
		}
		return nil
	}
	if err := stream(ctx, m.Payload, emit); err != nil {
		return c.failure(ctx, m.Method, err)
	}
	if ctx.Err() != nil {
		return interrupted()
	}
	// A stream's success is void, which encodes as an absent value.
	return map[string]any{"_tag": "Success"}
}

// errClientGone ends a stream whose socket can no longer be written to.
var errClientGone = errors.New("the client went away")

// Each unhandled method is reported once per run, so the log shows what clients ask for that
// the gateway lacks without repeating it on every call.
var reported sync.Map

func reportUnhandled(log *slog.Logger, method string, known, silenced bool) {
	if _, seen := reported.LoadOrStore(method, true); seen {
		return
	}
	switch {
	case !known:
		log.Warn("a client called a method no pinned T3 Code version has", "method", method, "answeredWith", answer(silenced))
	default:
		log.Info("unhandled method", "method", method, "answeredWith", answer(silenced))
	}
}

func answer(silenced bool) string {
	if silenced {
		return "silent stream"
	}
	return "error"
}

func silent(ctx context.Context, _ json.RawMessage, _ func(...any) error) error {
	<-ctx.Done()
	return nil
}

func (c *conn) failure(ctx context.Context, method string, err error) any {
	var failure *Failure
	if errors.As(err, &failure) {
		return map[string]any{"_tag": "Failure", "cause": []any{map[string]any{"_tag": "Fail", "error": failure.Value}}}
	}
	if ctx.Err() != nil || errors.Is(err, errClientGone) {
		return interrupted()
	}
	c.group.Log.Warn("call failed", "method", method, "error", err)
	return die(err.Error())
}

func die(message string) any {
	return map[string]any{"_tag": "Failure", "cause": []any{map[string]any{
		"_tag":   "Die",
		"defect": map[string]string{"name": "Error", "message": message},
	}}}
}

func interrupted() any {
	return map[string]any{"_tag": "Failure", "cause": []any{map[string]any{"_tag": "Interrupt", "fiberId": nil}}}
}

func (c *conn) write(message any) error {
	data, err := json.Marshal(message)
	if err != nil {
		c.group.Log.Error("unencodable message", "error", err)
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.ws.Write(c.ctx, websocket.MessageText, data)
}
