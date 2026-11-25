package gateway

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fakeRelay signs requests the way T3 Connect's relay does, and records what the gateway
// asks of it.
type fakeRelay struct {
	t       *testing.T
	key     ed25519.PrivateKey
	keyPEM  string
	server  *httptest.Server
	mu      sync.Mutex
	posted  map[string]map[string]any
	envKey  ed25519.PublicKey
	userID  string
	envID   string
	issuer  string
	tunnels int
}

func newFakeRelay(t *testing.T, envID string) *fakeRelay {
	t.Helper()
	public, private, _ := ed25519.GenerateKey(rand.Reader)
	der, _ := x509.MarshalPKIXPublicKey(public)
	r := &fakeRelay{t: t, key: private, keyPEM: string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})),
		posted: map[string]map[string]any{}, userID: "user_123", envID: envID}
	r.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(req.Body).Decode(&body)
		r.mu.Lock()
		r.posted[req.URL.Path] = body
		r.mu.Unlock()
		switch {
		case req.Header.Get("Authorization") != "Bearer env-credential":
			w.WriteHeader(http.StatusUnauthorized)
		case strings.HasSuffix(req.URL.Path, "/tunnel/recovery"):
			writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(r.server.Close)
	r.issuer = r.server.URL
	return r
}

// request signs a health or mint request for the environment.
func (r *fakeRelay) request(typ, scope string, extra map[string]any) string {
	r.t.Helper()
	now := time.Now().Unix()
	claims := map[string]any{
		"iss": r.issuer, "aud": "t3-env:" + r.envID, "sub": r.userID, "jti": newUUID(),
		"iat": now, "exp": now + 120, "environmentId": r.envID, "nonce": newUUID(), "scope": []string{scope},
	}
	for k, v := range extra {
		claims[k] = v
	}
	token, err := signJWT(r.key, typ, claims)
	if err != nil {
		r.t.Fatal(err)
	}
	return token
}

// verify checks a JWT the environment signed and returns its claims.
func verifyEnvironmentJWT(t *testing.T, token string, key ed25519.PublicKey, typ string) map[string]any {
	t.Helper()
	parts := strings.Split(token, ".")
	var header map[string]any
	var claims map[string]any
	if len(parts) != 3 || decodeSegment(parts[0], &header) != nil || decodeSegment(parts[1], &claims) != nil {
		t.Fatalf("not a JWT: %s", token)
	}
	signature, _ := base64.RawURLEncoding.DecodeString(parts[2])
	if header["typ"] != typ || header["alg"] != "EdDSA" || !ed25519.Verify(key, []byte(parts[0]+"."+parts[1]), signature) {
		t.Fatalf("bad signature or header %v", header)
	}
	return claims
}

// fakeCloudflared stands in for cloudflared: it reports a connection and waits, and records
// the connector token it was given.
func fakeCloudflared(t *testing.T) (tokenFile string) {
	t.Helper()
	dir := t.TempDir()
	tokenFile = filepath.Join(dir, "token")
	script := filepath.Join(dir, "cloudflared")
	body := "#!/bin/sh\nprintf '%s' \"$TUNNEL_TOKEN\" > " + tokenFile + "\necho 'INF Registered tunnel connection connIndex=0 protocol=quic'\nexec sleep 600\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("T3CODE_CLOUDFLARED_PATH", script)
	return tokenFile
}

// call makes an authenticated JSON request to the gateway.
func (e *env) call(method, path string, auth func(*http.Request), body any) (*http.Response, []byte) {
	e.t.Helper()
	var reader io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = strings.NewReader(string(raw))
	}
	req, _ := http.NewRequest(method, e.http.URL+path, reader)
	req.Header.Set("Content-Type", "application/json")
	if auth != nil {
		auth(req)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	return res, raw
}

func (e *env) asPaired(req *http.Request) { req.Header.Set("Authorization", "Bearer "+e.token) }

func decodeInto(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("not JSON: %s", raw)
	}
	return out
}

// Linking, the relay's health check, and a device getting in through T3 Connect, end to end
// against a fake relay and a fake cloudflared.
func TestT3ConnectLinkAndConnect(t *testing.T) {
	tokenFile := fakeCloudflared(t)
	e := newEnv(t)
	relay := newFakeRelay(t, e.hub.store.EnvironmentID())
	e.server.connect.http.Transport = relay.server.Client().Transport

	// A client paired by link may link the environment.
	_, raw := e.call("GET", "/api/connect/link-state", e.asPaired, nil)
	state := decodeInto(t, raw)
	check(t, "http:connect.linkState:success", state)
	if state["linked"] != false || state["linkableHere"] != true {
		t.Fatalf("link state = %s", raw)
	}

	// The link proof carries the environment's key, its loopback origin and the managed scope.
	challenge, _ := signJWT(relay.key, "t3-link-challenge+jwt", map[string]any{"iat": time.Now().Unix() - 5})
	res, raw := e.call("POST", "/api/connect/link-proof", e.asPaired, map[string]any{
		"challenge": challenge, "relayIssuer": relay.issuer + "/",
		"endpoint": map[string]string{"httpBaseUrl": e.http.URL, "wsBaseUrl": "ws://x", "providerKind": "cloudflare_tunnel"},
		"origin":   map[string]any{"localHttpHost": "127.0.0.1", "localHttpPort": 1},
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("link proof: %d %s", res.StatusCode, raw)
	}
	var proof string
	_ = json.Unmarshal(raw, &proof)
	check(t, "http:connect.linkProof:success", proof)
	var unverified map[string]any
	_ = decodeSegment(strings.Split(proof, ".")[1], &unverified)
	envKey, err := parsePublicKey(unverified["environmentPublicKey"].(string))
	if err != nil {
		t.Fatal(err)
	}
	relay.envKey = envKey
	claims := verifyEnvironmentJWT(t, proof, envKey, typLinkProof)
	_, port, _ := strings.Cut(e.server.boundAddr, ":")
	origin := claims["origin"].(map[string]any)
	if claims["aud"] != relay.issuer || claims["iss"] != "t3-env:"+relay.envID || origin["localHttpHost"] != "127.0.0.1" ||
		port != strings.TrimSuffix(strings.TrimSpace(jsonNumber(origin["localHttpPort"])), ".0") ||
		len(claims["scopes"].([]any)) != 2 || claims["descriptor"].(map[string]any)["environmentId"] != relay.envID {
		t.Fatalf("link proof claims = %v", claims)
	}

	// Installing the relay's answer registers the origin and starts cloudflared with the token.
	res, raw = e.call("POST", "/api/connect/relay-config", e.asPaired, map[string]any{
		"relayUrl": relay.issuer, "cloudUserId": relay.userID, "environmentCredential": "env-credential",
		"cloudMintPublicKey": relay.keyPEM,
		"endpointRuntime":    map[string]string{"providerKind": "cloudflare_tunnel", "connectorToken": "connector-token", "tunnelId": "tunnel-1"},
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("relay config: %d %s", res.StatusCode, raw)
	}
	check(t, "http:connect.relayConfig:success", decodeInto(t, raw))
	relay.mu.Lock()
	registration := relay.posted["/v1/environments/"+relay.envID+"/tunnel/recovery"]
	relay.mu.Unlock()
	registered := verifyEnvironmentJWT(t, registration["proof"].(string), envKey, typTunnelRecovery)
	if registered["action"] != "register" || registered["tunnelId"] != "tunnel-1" || registered["cloudUserId"] != relay.userID {
		t.Fatalf("registration claims = %v", registered)
	}
	waitForFile(t, tokenFile, "connector-token")

	// The relay's health check gets a signed answer, once.
	healthProof := relay.request(typHealthRequest, "environment:status", nil)
	res, raw = e.call("POST", "/api/t3-connect/health", nil, map[string]string{"proof": healthProof})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("health: %d %s", res.StatusCode, raw)
	}
	health := decodeInto(t, raw)
	check(t, "http:connect.health:success", health)
	signed := verifyEnvironmentJWT(t, health["proof"].(string), envKey, typHealthResponse)
	if signed["checkedAt"] != health["checkedAt"] || signed["status"] != "online" {
		t.Fatalf("health claims = %v", signed)
	}
	if res, _ := e.call("POST", "/api/t3-connect/health", nil, map[string]string{"proof": healthProof}); res.StatusCode != http.StatusConflict {
		t.Fatalf("a replayed health request answered %d", res.StatusCode)
	}
	if res, _ := e.call("POST", "/api/t3-connect/health", nil, map[string]string{
		"proof": relay.request(typHealthRequest, "environment:connect", nil),
	}); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("a health request with the wrong scope answered %d", res.StatusCode)
	}

	// The relay mints a credential bound to the device's key.
	device := newDPoPClient(t)
	jkt := device.jwk().thumbprint()
	res, raw = e.call("POST", "/api/t3-connect/mint-credential", nil, map[string]string{
		"proof": relay.request(typMintRequest, "environment:connect", map[string]any{"clientProofKeyThumbprint": jkt, "cnf": map[string]string{"jkt": jkt}}),
	})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("mint: %d %s", res.StatusCode, raw)
	}
	minted := decodeInto(t, raw)
	check(t, "http:connect.t3MintCredential:success", minted)
	mintClaims := verifyEnvironmentJWT(t, minted["proof"].(string), envKey, typMintResponse)
	expires, _ := time.Parse(time.RFC3339Nano, minted["expiresAt"].(string))
	if mintClaims["credential"] != minted["credential"] || int64(mintClaims["exp"].(float64)) != expires.Unix() || mintClaims["clientProofKeyThumbprint"] != jkt {
		t.Fatalf("mint claims = %v, outer = %v", mintClaims, minted)
	}

	// The device spends it with its own key; another key cannot.
	tokenURL := e.http.URL + "/oauth/token"
	exchange := func(client *dpopClient) (*http.Response, map[string]any) {
		form := "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange&subject_token=" + minted["credential"].(string) +
			"&subject_token_type=" + bootstrapTokenType + "&requested_token_type=" + accessTokenType
		req, _ := http.NewRequest("POST", tokenURL, strings.NewReader(form))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("DPoP", client.proof(t, "POST", tokenURL, "", time.Now()))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var body map[string]any
		_ = json.NewDecoder(res.Body).Decode(&body)
		return res, body
	}
	if res, _ := exchange(newDPoPClient(t)); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("another key spent the credential: %d", res.StatusCode)
	}
	res, tokenBody := exchange(device)
	if res.StatusCode != http.StatusOK || tokenBody["token_type"] != "DPoP" {
		t.Fatalf("exchange: %d %v", res.StatusCode, tokenBody)
	}
	check(t, "http:auth.token:success", tokenBody)
	accessToken := tokenBody["access_token"].(string)

	// The session needs a fresh proof of the key on every request.
	sessionURL := e.http.URL + "/api/auth/session"
	withProof := func(req *http.Request) {
		req.Header.Set("Authorization", "DPoP "+accessToken)
		req.Header.Set("DPoP", device.proof(t, req.Method, req.URL.String(), accessToken, time.Now()))
	}
	_, raw = e.call("GET", "/api/auth/session", withProof, nil)
	session := decodeInto(t, raw)
	check(t, "http:auth.session:success", session)
	if session["authenticated"] != true || session["sessionMethod"] != "dpop-access-token" {
		t.Fatalf("session = %s", raw)
	}
	_, raw = e.call("GET", "/api/auth/session", func(req *http.Request) { req.Header.Set("Authorization", "DPoP "+accessToken) }, nil)
	if decodeInto(t, raw)["authenticated"] != false {
		t.Fatal("a DPoP session worked without a proof")
	}
	_ = sessionURL
	// A T3 Connect session may manage the link but not reconfigure it.
	if res, _ := e.call("POST", "/api/connect/link-proof", withProof, map[string]any{}); res.StatusCode != http.StatusForbidden {
		t.Fatalf("a Connect session asked for a link proof and got %d", res.StatusCode)
	}
	if status := e.connect().call("cloud.getRelayClientStatus", map[string]any{}); status["_tag"] != "Success" {
		t.Fatalf("relay client status = %s", mustJSON(status))
	}

	// Its RPC ticket is bound to the key, and the socket upgrade proves it.
	_, raw = e.call("POST", "/api/auth/websocket-ticket/rpc", withProof, nil)
	ticket := decodeInto(t, raw)["ticket"].(string)
	wsURL := e.http.URL + "/ws"
	upgrade := device.proof(t, "GET", wsURL, ticket, time.Now())
	ws, _, err := websocket.Dial(context.Background(), strings.Replace(wsURL, "http", "ws", 1)+"?orchestrationProtocol=2&wsTicket="+ticket+"&dpop="+upgrade, nil)
	if err != nil {
		t.Fatalf("a bound ticket with its proof could not open the socket: %v", err)
	}
	ws.CloseNow()

	// Unlinking stops the tunnel and forgets the relay.
	e.call("POST", "/api/connect/unlink", e.asPaired, nil)
	_, raw = e.call("GET", "/api/connect/link-state", e.asPaired, nil)
	if decodeInto(t, raw)["linked"] != false {
		t.Fatalf("still linked: %s", raw)
	}
	if _, _, running := e.server.connect.tunnel.running(); running {
		t.Fatal("cloudflared outlived the link")
	}
}

func jsonNumber(v any) string {
	raw, _ := json.Marshal(v)
	return string(raw)
}

// waitForFile waits for the fake cloudflared to write what it was given.
func waitForFile(t *testing.T, path, want string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		if got, err := os.ReadFile(path); err == nil && string(got) == want {
			return
		}
		select {
		case <-deadline:
			got, _ := os.ReadFile(path)
			t.Fatalf("cloudflared got token %q, want %q", got, want)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Clients load the sidebar and threads over HTTP as well as the socket.
func TestOrchestrationOverHTTP(t *testing.T) {
	e := newEnv(t)
	get := func(path string) (int, map[string]any) {
		t.Helper()
		res, raw := e.call("GET", path, e.asPaired, nil)
		return res.StatusCode, decodeInto(t, raw)
	}

	status, shell := get("/api/orchestration/shell")
	check(t, "http:orchestration.shellSnapshot:success", shell)
	if status != http.StatusOK || len(shell["threads"].([]any)) == 0 {
		t.Fatalf("shell = %d %s", status, mustJSON(shell))
	}
	status, projects := get("/api/projects")
	check(t, "http:projects.snapshot:success", projects)
	if status != http.StatusOK || len(projects["projects"].([]any)) != 1 {
		t.Fatalf("projects = %d %s", status, mustJSON(projects))
	}
	status, thread := get("/api/orchestration/threads/sess-1")
	check(t, "http:orchestration.threadSnapshot:success", thread)
	if status != http.StatusOK || len(thread["projection"].(map[string]any)["turnItems"].([]any)) == 0 {
		t.Fatalf("thread = %d %s", status, mustJSON(thread))
	}
	status, bounded := get("/api/orchestration/threads/sess-1/bounded")
	check(t, "schema:OrchestrationV2ThreadProjection", bounded["projection"])
	if status != http.StatusOK || bounded["hasMoreHistory"] != false {
		t.Fatalf("bounded = %d %s", status, mustJSON(bounded))
	}
	if status, _ := get("/api/orchestration/threads/nope"); status != http.StatusNotFound {
		t.Fatalf("an unknown thread answered %d", status)
	}
	if res, _ := e.call("GET", "/api/orchestration/shell", nil, nil); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("the shell answered %d without a token", res.StatusCode)
	}
}
