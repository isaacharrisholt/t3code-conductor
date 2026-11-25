package gateway

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/isaacharrisholt/t3code-conductor/contracts"
	"github.com/isaacharrisholt/t3code-conductor/internal/rpc"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

// Version is set at build time; it shows as the environment's server version in T3 Code.
var Version = "dev"

const (
	accessTokenType    = "urn:ietf:params:oauth:token-type:access_token"
	bootstrapTokenType = "urn:t3:params:oauth:token-type:environment-bootstrap"
	pairingAlphabet    = "23456789ABCDEFGHJKLMNPQRSTUVWXYZ"
	pairingCodeLength  = 12
	pairingCodeTTL     = 15 * time.Minute
	ticketTTL          = 30 * time.Second
	// Paired clients keep their token until they are removed from the state file.
	tokenLifetime = 10 * 365 * 24 * time.Hour
)

// The scopes the gateway backs. T3 greys out controls whose scope is withheld, so a feature
// Conductor lacks never looks live.
var grantedScopes = []string{"orchestration:read", "orchestration:operate"}

type Server struct {
	hub      *Hub
	log      *slog.Logger
	listen   string
	onPaired func(link string)

	mu      sync.Mutex
	codes   map[string]time.Time
	tickets map[string]time.Time

	configSubs map[*subscriber]struct{}
}

func NewServer(hub *Hub, listen string, log *slog.Logger, onPairingLink func(link string)) *Server {
	s := &Server{
		hub: hub, log: log, listen: listen, onPaired: onPairingLink,
		codes: map[string]time.Time{}, tickets: map[string]time.Time{}, configSubs: map[*subscriber]struct{}{},
	}
	hub.configChanged = s.pushConfig
	return s
}

// PairingLink makes a one-time pairing code and the link T3 Code's "add environment" dialog
// takes. A code works once, within its lifetime.
func (s *Server) PairingLink(origin string) string {
	b := make([]byte, pairingCodeLength)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	for i := range b {
		b[i] = pairingAlphabet[int(b[i])%len(pairingAlphabet)]
	}
	code := string(b)
	s.mu.Lock()
	s.codes[code] = time.Now().Add(pairingCodeTTL)
	s.mu.Unlock()
	return origin + "/pair#token=" + code
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/t3/environment", s.descriptor)
	mux.HandleFunc("POST /oauth/token", s.token)
	mux.HandleFunc("GET /api/auth/session", s.session)
	mux.HandleFunc("POST /api/auth/websocket-ticket", s.ticket)
	mux.HandleFunc("POST /api/auth/websocket-ticket/{use}", s.ticket)
	mux.HandleFunc("GET /ws", s.websocket)
	mux.HandleFunc("GET /pair", s.pairPage)
	mux.HandleFunc("GET /{$}", s.pairPage)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		s.log.Debug("no such route", "method", r.Method, "path", r.URL.Path)
		http.NotFound(w, r)
	})
	return cors(mux)
}

// cors lets the hosted app and T3 Code's other origins call the gateway. It answers every
// request, as T3 Code's own server does, because the desktop app sends its preflights without an
// Origin header. A wildcard is safe: every route but the descriptor needs a bearer token, so no
// ambient credential is exposed.
func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "authorization, content-type, dpop, x-t3-orchestration-protocol, traceparent, b3")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Max-Age", "600")
		if r.Header.Get("Access-Control-Request-Private-Network") == "true" {
			w.Header().Set("Access-Control-Allow-Private-Network", "true")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func authInvalid(w http.ResponseWriter, reason string) {
	writeJSON(w, http.StatusUnauthorized, map[string]string{
		"_tag": "EnvironmentAuthInvalidError", "code": "auth_invalid", "reason": reason, "traceId": randomToken(8),
	})
}

func (s *Server) environment() t3.Descriptor {
	return t3.Descriptor{
		EnvironmentID:                s.hub.store.EnvironmentID(),
		Label:                        s.hub.cfg.Label,
		Platform:                     t3.Platform{OS: platformOS(), Arch: platformArch()},
		ServerVersion:                "t3code-conductor/" + Version,
		OrchestrationProtocolVersion: t3.OrchestrationProtocolVersion,
		// An absent capability is unsupported: clients hide what it gates.
		Capabilities: map[string]bool{
			"repositoryIdentity":    true,
			"connectionProbe":       true,
			"inlineMessageContext":  true,
			"threadSettlement":      true,
			"threadVisitedTracking": true,
		},
	}
}

func platformOS() string {
	switch runtime.GOOS {
	case "darwin", "linux", "windows":
		return runtime.GOOS
	}
	return "unknown"
}

func platformArch() string {
	switch runtime.GOARCH {
	case "arm64":
		return "arm64"
	case "amd64":
		return "x64"
	}
	return "other"
}

func (s *Server) authDescriptor(r *http.Request) t3.AuthDescriptor {
	policy := "remote-reachable"
	if host, _, err := net.SplitHostPort(s.listen); err == nil {
		if ip := net.ParseIP(host); (ip != nil && ip.IsLoopback()) || host == "localhost" {
			policy = "loopback-browser"
		}
	}
	return t3.AuthDescriptor{
		Policy:            policy,
		BootstrapMethods:  []string{"one-time-token"},
		SessionMethods:    []string{"bearer-access-token"},
		SessionCookieName: "t3code_conductor_session",
	}
}

func (s *Server) descriptor(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.environment())
}

func (s *Server) token(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		authInvalid(w, "missing_credential")
		return
	}
	code := strings.ToUpper(strings.TrimSpace(r.PostForm.Get("subject_token")))
	switch r.PostForm.Get("subject_token_type") {
	case bootstrapTokenType:
		s.mu.Lock()
		expiry, ok := s.codes[code]
		delete(s.codes, code)
		s.mu.Unlock()
		if !ok || time.Now().After(expiry) {
			authInvalid(w, "invalid_credential")
			return
		}
	default:
		authInvalid(w, "invalid_credential")
		return
	}
	label := firstNonEmpty(r.PostForm.Get("client_label"), r.PostForm.Get("client_os"), "T3 Code")
	token, err := s.hub.store.AddClient(label, s.hub.nowString())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"_tag": "EnvironmentInternalError", "code": "internal_error", "reason": "access_token_issuance_failed", "traceId": randomToken(8),
		})
		return
	}
	s.log.Info("paired a client", "label", label)
	if s.onPaired != nil {
		// The code is spent; offer a fresh one for the next device.
		s.onPaired(s.PairingLink(s.origin(r)))
	}
	writeJSON(w, http.StatusOK, t3.AccessToken{
		AccessToken: token, IssuedTokenType: accessTokenType, TokenType: "Bearer",
		ExpiresIn: tokenLifetime.Seconds(), Scope: strings.Join(grantedScopes, " "),
	})
}

// origin is where the client that made r reaches the gateway. A proxy in front, such as
// Tailscale Funnel, changes the scheme and host the gateway sees, so the public URL wins when
// one is set.
func (s *Server) origin(r *http.Request) string {
	if s.hub.cfg.PublicURL != "" {
		return s.hub.cfg.PublicURL
	}
	host := r.Host
	if host == "" {
		host = s.listen
	}
	return "http://" + host
}

func bearer(r *http.Request) string {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(token)
}

func (s *Server) authorised(r *http.Request) bool {
	token := bearer(r)
	return token != "" && s.hub.store.KnowsToken(token)
}

func (s *Server) session(w http.ResponseWriter, r *http.Request) {
	state := t3.AuthSession{Auth: s.authDescriptor(r)}
	if s.authorised(r) {
		state.Authenticated = true
		state.Scopes = grantedScopes
		state.SessionMethod = "bearer-access-token"
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) ticket(w http.ResponseWriter, r *http.Request) {
	if !s.authorised(r) {
		authInvalid(w, "invalid_credential")
		return
	}
	ticket := randomToken(24)
	expires := time.Now().Add(ticketTTL)
	s.mu.Lock()
	s.tickets[ticket] = expires
	for t, e := range s.tickets {
		if time.Now().After(e) {
			delete(s.tickets, t)
		}
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, t3.WebSocketTicket{Ticket: ticket, ExpiresAt: expires.UTC().Format(time.RFC3339Nano)})
}

func (s *Server) websocket(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if q.Get("orchestrationProtocol") != fmt.Sprint(t3.OrchestrationProtocolVersion) {
		http.Error(w, "This server speaks orchestration protocol 2.", http.StatusUpgradeRequired)
		return
	}
	ticket := q.Get("wsTicket")
	s.mu.Lock()
	expiry, ok := s.tickets[ticket]
	delete(s.tickets, ticket)
	s.mu.Unlock()
	if !ok || time.Now().After(expiry) {
		authInvalid(w, "invalid_credential")
		return
	}
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	ws.SetReadLimit(64 << 20)
	group := s.rpcGroup(r)
	err = group.Serve(r.Context(), ws)
	if status := websocket.CloseStatus(err); status == -1 && r.Context().Err() == nil {
		s.log.Debug("socket closed", "error", err)
	}
	ws.CloseNow()
}

func (s *Server) config(r *http.Request) t3.ServerConfig {
	s.hub.mu.Lock()
	problem := s.hub.problem
	s.hub.mu.Unlock()
	home, _ := os.UserHomeDir()
	return t3.ServerConfig{
		Environment:           s.environment(),
		Auth:                  s.authDescriptor(r),
		Cwd:                   firstNonEmpty(home, "/"),
		KeybindingsConfigPath: firstNonEmpty(home, "/") + "/.config/t3code-conductor/keybindings.json",
		Keybindings:           []any{},
		Issues:                []any{},
		Providers:             providers(s.hub.nowString(), problem == "", problem),
		AvailableEditors:      []string{},
		Observability:         t3.Observability{LogsDirectoryPath: firstNonEmpty(home, "/")},
		Settings:              map[string]any{"providerInstances": providerInstanceSettings()},
		ServerTime:            s.hub.nowString(),
	}
}

// pushConfig tells config subscribers the providers' status changed. Called with the hub lock
// held, so it only queues.
func (s *Server) pushConfig() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for sub := range s.configSubs {
		sub.push(struct{}{})
	}
}

func (s *Server) rpcGroup(r *http.Request) *rpc.Group {
	hub := s.hub
	return &rpc.Group{
		Log:           s.log,
		StreamMethods: contracts.StreamMethods(),
		Unary: map[string]rpc.Unary{
			"server.getConfig": func(context.Context, json.RawMessage) (any, error) { return s.config(r), nil },
			"server.probe": func(context.Context, json.RawMessage) (any, error) {
				return map[string]string{"serverTime": hub.nowString()}, nil
			},
			"server.refreshProviders": func(context.Context, json.RawMessage) (any, error) {
				return map[string]any{"providers": s.config(r).Providers}, nil
			},
			// Clients report activity every few seconds; the gateway has nothing to do with it.
			"server.reportClientActivity": func(context.Context, json.RawMessage) (any, error) { return nil, nil },
			// Settled sessions stay in the active list, so the archive is always empty.
			"orchestration.getArchivedShellSnapshot": func(context.Context, json.RawMessage) (any, error) {
				hub.mu.Lock()
				defer hub.mu.Unlock()
				return map[string]any{"schemaVersion": 2, "snapshotSequence": hub.seq, "projects": []any{}, "threads": []any{}}, nil
			},
			"vcs.listRefs":                  hub.ListRefs,
			"orchestration.dispatchCommand": hub.Dispatch,
			"orchestration.launchThread":    hub.Launch,
			"orchestration.getThreadProjection": func(ctx context.Context, payload json.RawMessage) (any, error) {
				var in struct {
					ThreadID string `json:"threadId"`
				}
				if err := json.Unmarshal(payload, &in); err != nil {
					return nil, err
				}
				if err := hub.loadTranscript(ctx, in.ThreadID); err != nil {
					return nil, err
				}
				hub.mu.Lock()
				defer hub.mu.Unlock()
				th, ok := hub.visibleThreadLocked(in.ThreadID)
				if !ok {
					return nil, threadNotFound(in.ThreadID)
				}
				return th.Projection(th.Workspace.ProjectID), nil
			},
		},
		Streams: map[string]rpc.Stream{
			"subscribeServerConfig": func(ctx context.Context, _ json.RawMessage, emit func(...any) error) error {
				sub := newSubscriber()
				s.mu.Lock()
				s.configSubs[sub] = struct{}{}
				s.mu.Unlock()
				defer func() {
					s.mu.Lock()
					delete(s.configSubs, sub)
					s.mu.Unlock()
				}()
				for {
					if err := emit(map[string]any{"version": 1, "type": "snapshot", "config": s.config(r)}); err != nil {
						return err
					}
					select {
					case <-ctx.Done():
						return nil
					case <-sub.notify:
						sub.take()
					}
				}
			},
			"subscribeServerLifecycle": func(ctx context.Context, _ json.RawMessage, emit func(...any) error) error {
				env := s.environment()
				home, _ := os.UserHomeDir()
				err := emit(
					map[string]any{"version": 1, "sequence": 1, "type": "welcome", "payload": map[string]any{
						"environment": env, "cwd": firstNonEmpty(home, "/"), "projectName": hub.cfg.Label, "bootstrapStatus": "complete",
					}},
					map[string]any{"version": 1, "sequence": 2, "type": "ready", "payload": map[string]any{
						"at": hub.nowString(), "environment": env,
					}},
				)
				if err != nil {
					return err
				}
				<-ctx.Done()
				return nil
			},
			"orchestration.subscribeShell": func(ctx context.Context, payload json.RawMessage, emit func(...any) error) error {
				var in struct {
					RequestCompletionMarker bool `json:"requestCompletionMarker"`
				}
				_ = json.Unmarshal(payload, &in)
				return hub.streamShell(ctx, in.RequestCompletionMarker, emit)
			},
			"orchestration.subscribeThread": func(ctx context.Context, payload json.RawMessage, emit func(...any) error) error {
				var in struct {
					ThreadID                string `json:"threadId"`
					RequestCompletionMarker bool   `json:"requestCompletionMarker"`
				}
				if err := json.Unmarshal(payload, &in); err != nil {
					return err
				}
				return hub.streamThread(ctx, in.ThreadID, in.RequestCompletionMarker, emit)
			},
		},
	}
}

func (s *Server) pairPage(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, pairPageHTML)
}

const pairPageHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Conductor for T3 Code</title>
<style>body{font:16px/1.5 system-ui,sans-serif;max-width:34rem;margin:4rem auto;padding:0 1rem;color:#222;background:#fff}
@media (prefers-color-scheme:dark){body{color:#ddd;background:#111}}code{font-size:.9em}</style></head>
<body><h1>Conductor for T3 Code</h1>
<p>This is a T3 Code environment that runs your threads on Conductor.</p>
<p>To connect, copy the whole address of this page, including the part after <code>#</code>, and paste it into T3 Code's <b>Add environment</b> dialog.</p>
</body></html>`
