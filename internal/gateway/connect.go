package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Connect links the gateway to T3 Connect, so devices on other networks reach it through a
// tunnel the relay provisions. A paired T3 client drives linking: it fetches a signed link
// proof here, links with the relay, and hands the relay's answer back to relay-config. The
// relay later asks, with requests it signs, for the gateway's health and for credentials that
// let a device in. The protocol follows T3 Code v0.1.12's apps/server/src/cloud.
type Connect struct {
	server *Server
	log    *slog.Logger
	tunnel *tunnel
	// For calls to the relay, which must not follow redirects.
	http *http.Client

	// Relay request ids and nonces already seen. A request is valid for five minutes, so
	// remembering them for longer stops a replay.
	replay replayGuard

	// Stops the background registration started for the current link.
	mu         sync.Mutex
	stopRetry  context.CancelFunc
	lastResult string
}

func newConnect(server *Server, log *slog.Logger, toolsDir string) *Connect {
	return &Connect{
		server: server,
		log:    log,
		tunnel: newTunnel(log, toolsDir),
		http: &http.Client{
			Timeout:       10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (c *Connect) store() *Store { return c.server.hub.store }

type endpoint struct {
	HTTPBaseURL  string `json:"httpBaseUrl"`
	WSBaseURL    string `json:"wsBaseUrl"`
	ProviderKind string `json:"providerKind"`
}

type origin struct {
	LocalHTTPHost string `json:"localHttpHost"`
	LocalHTTPPort int    `json:"localHttpPort"`
}

// origin is the gateway's loopback HTTP address, which the tunnel's ingress points at. It
// comes from the listening socket, never from a request.
func (c *Connect) origin() (origin, error) {
	host, port, err := net.SplitHostPort(c.server.boundAddr)
	if err != nil {
		return origin{}, err
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return origin{}, errors.New("no listening port")
	}
	ip := net.ParseIP(host)
	switch {
	case host == "" || (ip != nil && ip.IsUnspecified()):
		return origin{"127.0.0.1", n}, nil
	case host == "localhost" || (ip != nil && ip.IsLoopback()):
		if ip != nil && ip.To4() == nil {
			return origin{"::1", n}, nil
		}
		return origin{"127.0.0.1", n}, nil
	}
	return origin{}, fmt.Errorf("T3 Connect needs the gateway listening on loopback or every address, not %s", host)
}

func (c *Connect) signingKey() (SigningKey, error) { return c.store().Key() }

func (c *Connect) environmentID() string { return c.store().EnvironmentID() }

func httpError(w http.ResponseWriter, status int, tag, message string) {
	writeJSON(w, status, map[string]string{"_tag": tag, "message": message})
}

func badRequest(w http.ResponseWriter, message string) {
	httpError(w, http.StatusBadRequest, "EnvironmentHttpBadRequestError", message)
}

func readJSON(w http.ResponseWriter, r *http.Request, into any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(into); err != nil {
		badRequest(w, "The request body is not valid JSON.")
		return false
	}
	return true
}

// linkProof signs the claim a client takes to the relay to link this environment.
func (s *Server) linkProof(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePermission(w, r, "relay:configure"); !ok {
		return
	}
	var in struct {
		Challenge   string   `json:"challenge"`
		RelayIssuer string   `json:"relayIssuer"`
		Endpoint    endpoint `json:"endpoint"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	scopes := []string{"agent_activity_notifications"}
	switch in.Endpoint.ProviderKind {
	case "cloudflare_tunnel":
		scopes = append(scopes, "managed_tunnels")
	case "manual":
	default:
		badRequest(w, "Invalid managed endpoint origin.")
		return
	}
	o, err := s.connect.origin()
	if err != nil {
		badRequest(w, "Could not resolve local environment origin. "+err.Error())
		return
	}
	key, err := s.connect.signingKey()
	if err != nil {
		httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", "Could not load the environment's signing key.")
		return
	}
	private, err := parsePrivateKey(key.PrivateKey)
	if err != nil {
		httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", "The environment's signing key is unreadable.")
		return
	}
	// The challenge lends the relay's clock; the relay checks the challenge itself.
	iat, ok := jwtIssuedAt(in.Challenge)
	if !ok {
		iat = time.Now().Unix()
	}
	eid := s.connect.environmentID()
	proof, err := signJWT(private, typLinkProof, map[string]any{
		"iss": "t3-env:" + eid, "aud": normalizeIssuer(in.RelayIssuer), "sub": eid,
		"jti": newUUID(), "iat": iat, "exp": iat + relayProofLifetime,
		"challenge": in.Challenge, "descriptor": s.environment(), "environmentId": eid,
		"environmentPublicKey": strings.TrimSpace(key.PublicKey),
		"endpoint":             in.Endpoint, "origin": o, "scopes": scopes,
	})
	if err != nil {
		httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", "Could not sign the link proof.")
		return
	}
	noStore(w)
	writeJSON(w, http.StatusOK, proof)
}

// httpsOrigin checks a relay URL: an absolute HTTPS origin with nothing after the host.
func httpsOrigin(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil &&
		(u.Path == "" || u.Path == "/") && u.RawQuery == "" && u.Fragment == ""
}

// relayConfig installs what the relay answered a link with, then joins the managed tunnel.
func (s *Server) relayConfig(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePermission(w, r, "relay:configure"); !ok {
		return
	}
	var in struct {
		RelayURL              string         `json:"relayUrl"`
		RelayIssuer           string         `json:"relayIssuer"`
		CloudUserID           string         `json:"cloudUserId"`
		EnvironmentCredential string         `json:"environmentCredential"`
		CloudMintPublicKey    string         `json:"cloudMintPublicKey"`
		EndpointRuntime       *RuntimeConfig `json:"endpointRuntime"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	switch {
	case !httpsOrigin(in.RelayURL):
		badRequest(w, "Relay URL must be a secure absolute HTTPS URL.")
		return
	case in.RelayIssuer != "" && !httpsOrigin(in.RelayIssuer):
		badRequest(w, "Relay issuer must be a secure absolute HTTPS URL.")
		return
	case strings.TrimSpace(in.EnvironmentCredential) == "":
		badRequest(w, "Relay environment credential is required.")
		return
	case strings.TrimSpace(in.CloudUserID) == "":
		badRequest(w, "Cloud user id is required.")
		return
	case in.EndpointRuntime != nil && strings.TrimSpace(in.EndpointRuntime.ConnectorToken) == "":
		badRequest(w, "Invalid managed endpoint origin.")
		return
	}
	if _, err := parsePublicKey(in.CloudMintPublicKey); err != nil {
		badRequest(w, "Cloud mint public key must be a valid Ed25519 public key.")
		return
	}
	if existing := s.hub.store.ConnectLink(); existing != nil && !existing.Revoked && existing.CloudUserID != in.CloudUserID {
		httpError(w, http.StatusConflict, "EnvironmentHttpConflictError",
			"This environment is already linked to a different cloud account. Unlink it before switching accounts.")
		return
	}
	link := &ConnectLink{
		CloudUserID:           in.CloudUserID,
		RelayURL:              strings.TrimSpace(in.RelayURL),
		RelayIssuer:           firstNonEmpty(strings.TrimSpace(in.RelayIssuer), strings.TrimSpace(in.RelayURL)),
		EnvironmentCredential: in.EnvironmentCredential,
		MintPublicKey:         normalizePEM(in.CloudMintPublicKey),
		Runtime:               in.EndpointRuntime,
	}
	if existing := s.hub.store.ConnectLink(); existing != nil {
		link.HoldWebhooksWhileOffline = existing.HoldWebhooksWhileOffline
	}
	s.connect.stopRegistering()
	s.connect.tunnel.stop()
	if err := s.hub.store.UpdateConnectLink(func(l **ConnectLink) { *l = link }); err != nil {
		httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", "Could not persist environment relay configuration.")
		return
	}
	s.log.Info("linked to T3 Connect", "managedTunnel", link.Runtime != nil)
	if link.Runtime == nil {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "endpointRuntimeStatus": map[string]string{"status": "disabled"}})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	if err := s.connect.activate(ctx); err != nil {
		s.log.Warn("could not start the T3 Connect tunnel", "error", err)
		s.connect.keepRegistering()
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"_tag": "EnvironmentCloudEndpointUnavailableError", "message": "Managed endpoint origin could not be confirmed.",
			"endpointRuntimeStatus": map[string]string{"status": "disabled"},
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "endpointRuntimeStatus": s.connect.tunnel.status()})
}

type linkState struct {
	Linked                   bool         `json:"linked"`
	CloudUserID              *string      `json:"cloudUserId"`
	RelayURL                 *string      `json:"relayUrl"`
	RelayIssuer              *string      `json:"relayIssuer"`
	ManagedTunnelActive      bool         `json:"managedTunnelActive"`
	PublishAgentActivity     bool         `json:"publishAgentActivity"`
	HoldWebhooksWhileOffline bool         `json:"holdWebhooksWhileOffline"`
	LinkRevoked              bool         `json:"linkRevoked"`
	Reachability             reachability `json:"reachability,omitempty"`
	TunnelHostname           string       `json:"tunnelHostname,omitempty"`
	LinkableHere             *bool        `json:"linkableHere,omitempty"`
}

func (c *Connect) linkState(ctx context.Context, withReachability bool) linkState {
	link := c.store().ConnectLink()
	if link == nil {
		return linkState{}
	}
	state := linkState{
		Linked: true, CloudUserID: &link.CloudUserID, RelayURL: &link.RelayURL, RelayIssuer: &link.RelayIssuer,
		ManagedTunnelActive: link.Runtime != nil, HoldWebhooksWhileOffline: link.HoldWebhooksWhileOffline,
		LinkRevoked: link.Revoked, TunnelHostname: c.tunnel.hostname(ctx),
	}
	if withReachability {
		state.Reachability = c.reachability(ctx)
	}
	return state
}

func (s *Server) linkStateHandler(w http.ResponseWriter, r *http.Request) {
	g, ok := s.requirePermission(w, r, "relay:read")
	if !ok {
		return
	}
	state := s.connect.linkState(r.Context(), false)
	linkable := g.can("relay:configure") && g.can("relay:write")
	state.LinkableHere = &linkable
	writeJSON(w, http.StatusOK, state)
}

// reachability is T3's reachability union: reachable, or unreachable with a cause.
type reachability = map[string]any

// reachability checks the tunnel end to end: the gateway's public descriptor, fetched through
// the tunnel's public hostname.
func (c *Connect) reachability(ctx context.Context) reachability {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	unreachable := func(cause, reason, fix string) reachability {
		return reachability{"status": "unreachable", "checkedAt": now, "cause": cause, "reason": reason, "hint": nil, "fix": fix}
	}
	link := c.store().ConnectLink()
	if link == nil || link.Runtime == nil {
		return unreachable("not_linked", "This environment is not linked to T3 Connect.", "Link it to T3 Connect.")
	}
	connections, protocol, running := c.tunnel.running()
	if !running {
		return unreachable("connector_not_running", "cloudflared is not running.", "Check the gateway's log for cloudflared errors.")
	}
	host := c.tunnel.hostname(ctx)
	if host == "" || connections == 0 {
		return unreachable("connector_not_ready", "cloudflared has not connected to Cloudflare yet.", "Wait a moment and check again.")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+host+"/.well-known/t3/environment", nil)
	if err != nil {
		return unreachable("unexpected_response", err.Error(), "Check the tunnel's hostname.")
	}
	req.Header.Set("Accept", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return unreachable("timeout", "The tunnel did not answer: "+err.Error(), "Check this machine's network connection.")
	}
	res.Body.Close()
	switch {
	case res.StatusCode == http.StatusOK:
		var p any
		if protocol != "" {
			p = protocol
		}
		return reachability{"status": "reachable", "checkedAt": now, "readyConnections": connections, "protocol": p}
	case res.StatusCode == http.StatusBadGateway:
		return unreachable("origin_unreachable", "Cloudflare could not reach the gateway.", "Restart the gateway.")
	case res.StatusCode == 530:
		return unreachable("no_connector", "Cloudflare has no connector for this tunnel.", "Restart the gateway.")
	}
	return unreachable("unexpected_response", fmt.Sprintf("The tunnel answered HTTP %d.", res.StatusCode), "Check again in a moment.")
}

func (s *Server) reachabilityHandler(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePermission(w, r, "relay:read"); !ok {
		return
	}
	writeJSON(w, http.StatusOK, s.connect.reachability(r.Context()))
}

func (s *Server) unlink(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePermission(w, r, "relay:write"); !ok {
		return
	}
	s.connect.stopRegistering()
	s.connect.tunnel.stop()
	if err := s.hub.store.UpdateConnectLink(func(l **ConnectLink) { *l = nil }); err != nil {
		httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", "Could not remove the environment's relay configuration.")
		return
	}
	s.log.Info("unlinked from T3 Connect")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "endpointRuntimeStatus": map[string]string{"status": "disabled"}})
}

// preferences keeps the webhook preference. Agent activity publishing is not implemented, so
// it always reads as off.
func (s *Server) preferences(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePermission(w, r, "relay:write"); !ok {
		return
	}
	var in struct {
		HoldWebhooksWhileOffline *bool `json:"holdWebhooksWhileOffline"`
	}
	if !readJSON(w, r, &in) {
		return
	}
	if s.hub.store.ConnectLink() == nil {
		badRequest(w, "Link this environment to T3 Connect first.")
		return
	}
	if in.HoldWebhooksWhileOffline != nil {
		_ = s.hub.store.UpdateConnectLink(func(l **ConnectLink) {
			if *l != nil {
				(*l).HoldWebhooksWhileOffline = *in.HoldWebhooksWhileOffline
			}
		})
	}
	writeJSON(w, http.StatusOK, s.connect.linkState(r.Context(), false))
}

func (s *Server) liveActivityPreference(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePermission(w, r, "relay:write"); !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": false})
}

// relayRequest verifies a signed relay request and spends its id and nonce.
func (s *Server) relayRequest(w http.ResponseWriter, r *http.Request, typ, scope, what string) (relayClaims, *ConnectLink, bool) {
	var in struct {
		Proof string `json:"proof"`
	}
	if !readJSON(w, r, &in) {
		return relayClaims{}, nil, false
	}
	link := s.hub.store.ConnectLink()
	invalid := func() (relayClaims, *ConnectLink, bool) {
		httpError(w, http.StatusUnauthorized, "EnvironmentHttpUnauthorizedError", "Invalid cloud "+what+" request.")
		return relayClaims{}, nil, false
	}
	if link == nil || link.Revoked {
		return invalid()
	}
	key, err := parsePublicKey(link.MintPublicKey)
	if err != nil {
		return invalid()
	}
	now := time.Now()
	claims, err := verifyRelayRequest(in.Proof, key, typ, link.RelayIssuer, s.connect.environmentID(), link.CloudUserID, scope, now)
	if err != nil {
		return invalid()
	}
	if typ == typMintRequest && (claims.ClientProofKeyThumbprint == "" || claims.Cnf == nil || claims.Cnf.Jkt != claims.ClientProofKeyThumbprint) {
		return invalid()
	}
	jtiFresh := s.connect.replay.consume("cloud-"+what+"-jti", claims.Jti, now)
	nonceFresh := s.connect.replay.consume("cloud-"+what+"-nonce", claims.Nonce, now)
	if !jtiFresh || !nonceFresh {
		httpError(w, http.StatusConflict, "EnvironmentHttpConflictError", "Cloud "+what+" request was already consumed.")
		return relayClaims{}, nil, false
	}
	return claims, link, true
}

func (s *Server) environmentSigner() (func(typ string, payload map[string]any) (string, error), error) {
	key, err := s.connect.signingKey()
	if err != nil {
		return nil, err
	}
	private, err := parsePrivateKey(key.PrivateKey)
	if err != nil {
		return nil, err
	}
	return func(typ string, payload map[string]any) (string, error) { return signJWT(private, typ, payload) }, nil
}

// connectHealth answers the relay's signed status check with a signed one of its own.
func (s *Server) connectHealth(w http.ResponseWriter, r *http.Request) {
	claims, link, ok := s.relayRequest(w, r, typHealthRequest, "environment:status", "health")
	if !ok {
		return
	}
	sign, err := s.environmentSigner()
	if err != nil {
		httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", "Could not answer cloud health request.")
		return
	}
	now := time.Now()
	eid := s.connect.environmentID()
	descriptor := s.environment()
	checkedAt := now.UTC().Format(time.RFC3339Nano)
	proof, err := sign(typHealthResponse, map[string]any{
		"iss": "t3-env:" + eid, "aud": normalizeIssuer(link.RelayIssuer), "sub": eid,
		"jti": newUUID(), "iat": now.Unix(), "exp": now.Unix() + relayProofLifetime,
		"environmentId": eid, "requestNonce": claims.Nonce, "status": "online",
		"descriptor": descriptor, "checkedAt": checkedAt,
	})
	if err != nil {
		httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", "Could not answer cloud health request.")
		return
	}
	noStore(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"environmentId": eid, "status": "online", "descriptor": descriptor, "checkedAt": checkedAt, "proof": proof,
	})
}

// connectMint issues a credential for one device, bound to its DPoP key, at the relay's
// signed request. The device spends it at /oauth/token.
func (s *Server) connectMint(w http.ResponseWriter, r *http.Request) {
	claims, link, ok := s.relayRequest(w, r, typMintRequest, "environment:connect", "mint")
	if !ok {
		return
	}
	sign, err := s.environmentSigner()
	if err != nil {
		httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", "Could not issue cloud connection credential.")
		return
	}
	now := time.Now()
	credential, expires := s.mintConnectCredential(claims.ClientProofKeyThumbprint, now)
	eid := s.connect.environmentID()
	proof, err := sign(typMintResponse, map[string]any{
		"iss": "t3-env:" + eid, "aud": normalizeIssuer(link.RelayIssuer), "sub": eid,
		"jti": newUUID(), "iat": now.Unix(), "exp": expires.Unix(),
		"environmentId": eid, "clientProofKeyThumbprint": claims.ClientProofKeyThumbprint,
		"requestNonce": claims.Nonce, "credential": credential,
	})
	if err != nil {
		httpError(w, http.StatusInternalServerError, "EnvironmentHttpInternalServerError", "Could not issue cloud connection credential.")
		return
	}
	noStore(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"credential": credential, "expiresAt": expires.UTC().Format(time.RFC3339Nano), "proof": proof,
	})
}

// relayError is a relay call that failed; Status is zero when no answer came.
type relayError struct {
	Status  int
	Message string
}

func (e *relayError) Error() string { return e.Message }

func (c *Connect) callRelay(ctx context.Context, link *ConnectLink, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	u := strings.TrimRight(link.RelayURL, "/") + "/v1/environments/" + url.PathEscape(c.environmentID()) + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+link.EnvironmentCredential)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "t3code-conductor")
	res, err := c.http.Do(req)
	if err != nil {
		return &relayError{Message: "Could not reach T3 Connect: " + err.Error()}
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return &relayError{Status: res.StatusCode, Message: fmt.Sprintf("T3 Connect answered HTTP %d.", res.StatusCode)}
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// tunnelProof is the signed request to register or recover the environment's tunnel.
func (c *Connect) tunnelProof(link *ConnectLink, o origin, action, tunnelID string) (string, error) {
	sign, err := c.server.environmentSigner()
	if err != nil {
		return "", err
	}
	now := time.Now().Unix()
	eid := c.environmentID()
	claims := map[string]any{
		"iss": "t3-env:" + eid, "aud": normalizeIssuer(link.RelayIssuer), "sub": eid,
		"jti": newUUID(), "iat": now, "exp": now + 60,
		"action": action, "environmentId": eid, "cloudUserId": link.CloudUserID, "origin": o,
	}
	if action == "register" {
		claims["tunnelId"] = tunnelID
	}
	return sign(typTunnelRecovery, claims)
}

// activate registers the gateway's origin with the relay and starts cloudflared. A tunnel the
// relay no longer has is recovered first, which gives a new connector token.
func (c *Connect) activate(ctx context.Context) error {
	link := c.store().ConnectLink()
	if link == nil || link.Runtime == nil {
		c.tunnel.stop()
		return nil
	}
	if link.Revoked {
		return errors.New("T3 Connect refused this environment's credential; link it again")
	}
	if _, _, _, ok := c.tunnel.resolve(); !ok {
		if err := c.tunnel.install(ctx, func(string) {}); err != nil {
			return err
		}
	}
	o, err := c.origin()
	if err != nil {
		return err
	}
	if link.Runtime.TunnelID != "" {
		proof, err := c.tunnelProof(link, o, "register", link.Runtime.TunnelID)
		if err != nil {
			return err
		}
		var answer struct {
			Status string `json:"status"`
		}
		err = c.callRelay(ctx, link, "/tunnel/recovery", map[string]any{
			"cloudUserId": link.CloudUserID, "tunnelId": link.Runtime.TunnelID, "origin": o, "proof": proof,
		}, &answer)
		if err != nil {
			return c.noteRelayError(link, err)
		}
		if answer.Status == "ready" {
			c.clearRevoked(link)
			return c.tunnel.start(*link.Runtime)
		}
	}
	proof, err := c.tunnelProof(link, o, "recover", "")
	if err != nil {
		return err
	}
	var recovered struct {
		EndpointRuntime RuntimeConfig `json:"endpointRuntime"`
	}
	if err := c.callRelay(ctx, link, "/tunnel", map[string]any{"cloudUserId": link.CloudUserID, "origin": o, "proof": proof}, &recovered); err != nil {
		return c.noteRelayError(link, err)
	}
	if recovered.EndpointRuntime.ProviderKind != "cloudflare_tunnel" || recovered.EndpointRuntime.ConnectorToken == "" {
		return errors.New("T3 Connect recovered the tunnel with an unusable runtime")
	}
	stale := false
	err = c.store().UpdateConnectLink(func(l **ConnectLink) {
		// A newer link or an unlink wins over this recovery.
		if *l == nil || (*l).EnvironmentCredential != link.EnvironmentCredential {
			stale = true
			return
		}
		runtime := recovered.EndpointRuntime
		(*l).Runtime = &runtime
		(*l).Revoked = false
	})
	if err != nil || stale {
		return errors.New("the link changed while its tunnel was being recovered")
	}
	return c.tunnel.start(recovered.EndpointRuntime)
}

// noteRelayError marks the link revoked when the relay refuses its credential.
func (c *Connect) noteRelayError(link *ConnectLink, err error) error {
	var relayErr *relayError
	if errors.As(err, &relayErr) && relayErr.Status == http.StatusUnauthorized {
		_ = c.store().UpdateConnectLink(func(l **ConnectLink) {
			if *l != nil && (*l).EnvironmentCredential == link.EnvironmentCredential {
				(*l).Revoked = true
			}
		})
	}
	return err
}

func (c *Connect) clearRevoked(link *ConnectLink) {
	if !link.Revoked {
		return
	}
	_ = c.store().UpdateConnectLink(func(l **ConnectLink) {
		if *l != nil {
			(*l).Revoked = false
		}
	})
}

// keepRegistering retries activation in the background with a growing delay, until it works,
// the link goes, or the relay refuses the credential.
func (c *Connect) keepRegistering() {
	ctx, cancel := context.WithCancel(context.Background())
	c.mu.Lock()
	if c.stopRetry != nil {
		c.stopRetry()
	}
	c.stopRetry = cancel
	c.mu.Unlock()
	go func() {
		delay := time.Second
		for {
			err := c.activate(ctx)
			if err == nil || ctx.Err() != nil {
				return
			}
			var relayErr *relayError
			if errors.As(err, &relayErr) && relayErr.Status == http.StatusUnauthorized {
				c.log.Warn("T3 Connect refused this environment; link it again from T3 Code")
				return
			}
			c.log.Warn("T3 Connect tunnel not ready; retrying", "error", err, "in", delay)
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			delay = min(delay*2, 5*time.Minute)
		}
	}()
}

func (c *Connect) stopRegistering() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopRetry != nil {
		c.stopRetry()
		c.stopRetry = nil
	}
}

// Start rejoins the tunnel of a link made before the gateway restarted.
func (c *Connect) Start() {
	if link := c.store().ConnectLink(); link != nil && link.Runtime != nil && !link.Revoked {
		c.keepRegistering()
	}
}

// Stop ends the tunnel when the gateway shuts down; the relay keeps the link.
func (c *Connect) Stop() {
	c.stopRegistering()
	c.tunnel.stop()
}
