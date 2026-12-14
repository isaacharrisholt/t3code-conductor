package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/isaacharrisholt/t3code-conductor/contracts"
	"github.com/isaacharrisholt/t3code-conductor/internal/rpc"
	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

// Version is set at build time; it shows as the environment's server version in T3 Code.
var Version = "dev"

type Server struct {
	hub      *Hub
	log      *slog.Logger
	listen   string
	onPaired func(link string)
	// The address the gateway actually listens on; T3 Connect's tunnel points at it.
	boundAddr string
	connect   *Connect

	mu           sync.Mutex
	codes        map[string]time.Time
	tickets      map[string]wsTicket
	connectCodes map[string]connectCredential
	sessions     map[string]*connectSession
	dpopReplay   replayGuard

	configSubs map[*subscriber]struct{}
}

// NewServer makes the gateway's HTTP server. toolsDir is where it installs cloudflared for
// T3 Connect.
func NewServer(hub *Hub, listen, toolsDir string, log *slog.Logger, onPairingLink func(link string)) *Server {
	s := &Server{
		hub: hub, log: log, listen: listen, onPaired: onPairingLink,
		codes: map[string]time.Time{}, tickets: map[string]wsTicket{}, configSubs: map[*subscriber]struct{}{},
		connectCodes: map[string]connectCredential{}, sessions: map[string]*connectSession{},
	}
	s.connect = newConnect(s, log, toolsDir)
	hub.configChanged = s.pushConfig
	return s
}

// SetBoundAddr records where the gateway listens, which T3 Connect's tunnel points at.
func (s *Server) SetBoundAddr(addr string) { s.boundAddr = addr }

// Connect is the server's T3 Connect link.
func (s *Server) Connect() *Connect { return s.connect }

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/t3/environment", s.descriptor)
	mux.HandleFunc("POST /oauth/token", s.token)
	mux.HandleFunc("GET /api/auth/session", s.session)
	mux.HandleFunc("POST /api/auth/websocket-ticket", s.ticket)
	mux.HandleFunc("POST /api/auth/websocket-ticket/{use}", s.ticket)
	mux.HandleFunc("GET /ws", s.websocket)
	mux.HandleFunc("GET /api/orchestration/shell", s.shellSnapshotHTTP)
	mux.HandleFunc("GET /api/orchestration/threads/{threadId}", s.threadSnapshotHTTP("full"))
	mux.HandleFunc("GET /api/orchestration/threads/{threadId}/bounded", s.threadSnapshotHTTP("bounded"))
	mux.HandleFunc("GET /api/orchestration/threads/{threadId}/history", s.threadSnapshotHTTP("history"))
	mux.HandleFunc("GET /api/projects", s.projectsSnapshotHTTP)
	// Signed links instead of the bearer token; see attachments.go.
	mux.HandleFunc("POST /api/attachments/upload/{token}", s.hub.ServeUpload)
	mux.HandleFunc("GET /api/assets/{token}/{name}", s.hub.ServeAsset)
	mux.HandleFunc("POST /api/connect/link-proof", s.linkProof)
	mux.HandleFunc("POST /api/connect/relay-config", s.relayConfig)
	mux.HandleFunc("GET /api/connect/link-state", s.linkStateHandler)
	mux.HandleFunc("POST /api/connect/reachability", s.reachabilityHandler)
	mux.HandleFunc("POST /api/connect/unlink", s.unlink)
	mux.HandleFunc("POST /api/connect/preferences", s.preferences)
	mux.HandleFunc("POST /api/connect/live-activity-preference", s.liveActivityPreference)
	mux.HandleFunc("POST /api/t3-connect/health", s.connectHealth)
	mux.HandleFunc("POST /api/t3-connect/mint-credential", s.connectMint)
	mux.HandleFunc("GET /pair", s.pairPage)
	mux.HandleFunc("GET /{$}", s.pairPage)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// A client asking for something the gateway lacks is worth seeing without --verbose.
		s.log.Warn("no such route", "method", r.Method, "path", r.URL.Path)
		http.NotFound(w, r)
	})
	return cors(mux)
}

// cors lets the hosted app and T3 Code's other origins call the gateway. It answers every
// request, as T3 Code's own server does, because the desktop app sends its preflights without an
// Origin header. A wildcard is safe: every route but the descriptor needs a bearer token or a
// signed link, so no ambient credential is exposed.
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
			"threadPinning":         true,
			"threadPinReorder":      true,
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

func (s *Server) authDescriptor() t3.AuthDescriptor {
	policy := "remote-reachable"
	if host, _, err := net.SplitHostPort(s.listen); err == nil {
		if ip := net.ParseIP(host); (ip != nil && ip.IsLoopback()) || host == "localhost" {
			policy = "loopback-browser"
		}
	}
	return t3.AuthDescriptor{
		Policy:            policy,
		BootstrapMethods:  []string{"one-time-token"},
		SessionMethods:    []string{"bearer-access-token", "dpop-access-token"},
		SessionCookieName: "t3code_conductor_session",
	}
}

func (s *Server) descriptor(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.environment())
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

func (s *Server) websocket(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if q.Get("orchestrationProtocol") != fmt.Sprint(t3.OrchestrationProtocolVersion) {
		http.Error(w, "This server speaks orchestration protocol 2.", http.StatusUpgradeRequired)
		return
	}
	if !s.spendTicket(r) {
		authInvalid(w, "invalid_credential")
		return
	}
	// Opening a long thread sends its whole timeline, which can run to 19 MB. Compressed, that
	// is a third of the size. Keeping the compression context between frames also shrinks the
	// many small updates, which repeat each other's field names.
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true, CompressionMode: websocket.CompressionContextTakeover})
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
	problem := s.hub.problemLocked()
	catalogue := s.hub.catalogue
	s.hub.mu.Unlock()
	home, _ := os.UserHomeDir()
	return t3.ServerConfig{
		Environment:           s.environment(),
		Auth:                  s.authDescriptor(),
		Cwd:                   firstNonEmpty(home, "/"),
		KeybindingsConfigPath: firstNonEmpty(home, "/") + "/.config/t3code-conductor/keybindings.json",
		Keybindings:           []any{},
		Issues:                []any{},
		Providers:             catalogue.providers(s.hub.nowString(), problem == "", problem),
		AvailableEditors:      []string{},
		Observability:         t3.Observability{LogsDirectoryPath: firstNonEmpty(home, "/")},
		Settings:              s.settings(),
		ServerTime:            s.hub.nowString(),
	}
}

// settings are the stored T3 settings, with the gateway's own provider instances, which clients
// need to see enabled.
func (s *Server) settings() map[string]any {
	settings := s.hub.store.Settings()
	settings["providerInstances"] = providerInstanceSettings()
	return settings
}

func (s *Server) updateSettings(_ context.Context, payload json.RawMessage) (any, error) {
	var in struct {
		Patch map[string]any `json:"patch"`
	}
	if err := json.Unmarshal(payload, &in); err != nil {
		return nil, err
	}
	_, err := s.hub.store.UpdateSettings(func(current map[string]any) (map[string]any, error) {
		return applySettingsPatch(current, in.Patch)
	})
	var unsupported *unsupportedSettingError
	if errors.As(err, &unsupported) {
		return nil, rpc.Fail(map[string]any{
			"_tag": "ServerSettingsError", "settingsPath": unsupported.setting, "operation": "write-managed-setting",
			"managedSetting": unsupported.setting, "managedBy": "the Conductor gateway",
		})
	}
	if err != nil {
		return nil, err
	}
	s.pushConfig()
	return s.settings(), nil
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
			"server.getSettings":    func(context.Context, json.RawMessage) (any, error) { return s.settings(), nil },
			"server.updateSettings": s.updateSettings,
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
			"vcs.listRefs":      hub.ListRefs,
			"vcs.refreshStatus": hub.RefreshVcsStatus,
			// Conductor's workspaces have no local checkout: no source control to find, no task
			// folder, and no workspace file to serve.
			"server.discoverSourceControl": func(context.Context, json.RawMessage) (any, error) {
				return map[string]any{"versionControlSystems": []any{}, "sourceControlProviders": []any{}}, nil
			},
			"workspace.taskFolder": func(context.Context, json.RawMessage) (any, error) {
				return map[string]any{"taskFolder": nil}, nil
			},
			"assets.createUrl":              hub.CreateAssetURL,
			"assets.persistChatAttachments": hub.PersistChatAttachments,
			"attachments.createUploadUrl":   hub.CreateUploadURL,
			"attachments.delete":            hub.DeleteAttachment,
			"cloud.getRelayClientStatus": func(context.Context, json.RawMessage) (any, error) {
				return s.connect.tunnel.relayClientStatus(), nil
			},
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
				if err := emit(map[string]any{"version": 1, "type": "snapshot", "config": s.config(r)}); err != nil {
					return err
				}
				for {
					select {
					case <-ctx.Done():
						return nil
					case <-sub.notify:
						sub.take()
					}
					config := s.config(r)
					// A fresh snapshot carries the providers' status; settings have their own event.
					if err := emit(
						map[string]any{"version": 1, "type": "snapshot", "config": config},
						map[string]any{"version": 1, "type": "settingsUpdated", "payload": map[string]any{"settings": config.Settings}},
					); err != nil {
						return err
					}
				}
			},
			// Conductor runs no scheduled tasks; an empty list beats a page that never loads.
			"scheduledTasks.subscribe": func(ctx context.Context, _ json.RawMessage, emit func(...any) error) error {
				if err := emit(map[string]any{"tasks": []any{}, "timeZone": nil}); err != nil {
					return err
				}
				<-ctx.Done()
				return nil
			},
			"subscribeVcsStatus":     hub.StreamVcsStatus,
			"subscribeWorktreeSetup": hub.StreamWorktreeSetup,
			// The gateway has no simulators or devices, and clones no projects.
			"subscribeDeviceState": func(ctx context.Context, _ json.RawMessage, emit func(...any) error) error {
				err := emit(map[string]any{
					"hostStatus": "disabled", "hostStatusDetail": "Conductor runs no devices.", "hostStatuses": map[string]any{},
					"devices": []any{}, "sessions": []any{}, "onboardingCompleted": false, "agentAccessEnabled": false,
					"hubBasePath": "", "revision": 0, "hosts": []any{},
				})
				if err != nil {
					return err
				}
				<-ctx.Done()
				return nil
			},
			"subscribeProjectClones": func(ctx context.Context, _ json.RawMessage, emit func(...any) error) error {
				if err := emit([]any{}); err != nil {
					return err
				}
				<-ctx.Done()
				return nil
			},
			"cloud.installRelayClient": func(ctx context.Context, _ json.RawMessage, emit func(...any) error) error {
				err := s.connect.tunnel.install(ctx, func(stage string) {
					_ = emit(map[string]string{"type": "progress", "stage": stage})
				})
				var failed *installError
				if errors.As(err, &failed) {
					return rpc.Fail(map[string]string{"_tag": "RelayClientInstallFailedError", "reason": failed.reason, "message": failed.message})
				}
				if err != nil {
					return err
				}
				return emit(map[string]any{"type": "complete", "status": s.connect.tunnel.relayClientStatus()})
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
