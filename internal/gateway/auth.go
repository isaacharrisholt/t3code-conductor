package gateway

import (
	"crypto/rand"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/t3"
)

const (
	accessTokenType    = "urn:ietf:params:oauth:token-type:access_token"
	bootstrapTokenType = "urn:t3:params:oauth:token-type:environment-bootstrap"
	pairingAlphabet    = "23456789ABCDEFGHJKLMNPQRSTUVWXYZ"
	pairingCodeLength  = 12
	pairingCodeTTL     = 15 * time.Minute
	ticketTTL          = 30 * time.Second
	// Clients paired by link keep their token until they are removed from the state file.
	pairedTokenLifetime = 10 * 365 * 24 * time.Hour
	// T3 Connect: a credential the relay fetches for a device, and the session it buys. The
	// session does not renew; the device asks the relay for another credential.
	connectCredentialTTL = 2 * time.Minute
	connectSessionTTL    = time.Hour
)

// What each kind of client may do. T3 greys out controls whose permission is withheld, so a
// feature Conductor lacks never looks live. A client paired by link belongs to the person who
// runs the gateway, so it may also link the gateway to T3 Connect (relay:configure). A T3 Connect
// session gets the narrower grant T3's own server gives it.
//
// filesystem:read is the exception: Conductor's API reads no workspace files, but T3 loads an
// image an agent's reply links by path only with it, and the gateway can serve those the agent
// read itself (linkedImage). T3's other file features it lights up, such as opening a file from
// a link, find nothing to read.
var (
	pairedPermissions  = []string{"orchestration:read", "orchestration:operate", "settings:write", "filesystem:read", "relay:read", "relay:write", "relay:configure"}
	connectPermissions = []string{"orchestration:read", "orchestration:operate", "settings:write", "filesystem:read", "relay:read", "relay:write"}
	// The legacy `scopes` field of a session holds only these; `permissions` holds the rest.
	legacyScopes = []string{"orchestration:read", "orchestration:operate", "relay:read", "relay:write", "terminal:operate", "access:read", "access:write"}
)

// grant is an authenticated caller.
type grant struct {
	permissions []string
	method      string // bearer-access-token | dpop-access-token
	// Set for a DPoP session: every request must prove this key.
	thumbprint string
	sessionID  string
	expiresAt  time.Time
}

func (g grant) can(permission string) bool { return slices.Contains(g.permissions, permission) }

type connectCredential struct {
	thumbprint string
	expiresAt  time.Time
}

type connectSession struct {
	id         string
	thumbprint string
	expiresAt  time.Time
}

type wsTicket struct {
	expiresAt time.Time
	// Set when the ticket is bound to a DPoP key, which the upgrade must prove.
	thumbprint string
}

// pairingCode is a random code from T3's pairing alphabet.
func pairingCode() string {
	b := make([]byte, pairingCodeLength)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	for i := range b {
		b[i] = pairingAlphabet[int(b[i])%len(pairingAlphabet)]
	}
	return string(b)
}

// PairingLink makes a one-time pairing code and the link T3 Code's "add environment" dialog
// takes. A code works once, within its lifetime.
func (s *Server) PairingLink(origin string) string {
	code := pairingCode()
	s.mu.Lock()
	s.codes[code] = time.Now().Add(pairingCodeTTL)
	s.mu.Unlock()
	return origin + "/pair#token=" + code
}

// mintConnectCredential makes the single-use credential the relay hands a device, bound to
// that device's DPoP key. Expiry is whole seconds: the relay checks it against the signed exp.
func (s *Server) mintConnectCredential(thumbprint string, now time.Time) (string, time.Time) {
	code := pairingCode()
	expires := now.Add(connectCredentialTTL).Truncate(time.Second)
	s.mu.Lock()
	defer s.mu.Unlock()
	for c, cred := range s.connectCodes {
		if now.After(cred.expiresAt) {
			delete(s.connectCodes, c)
		}
	}
	s.connectCodes[code] = connectCredential{thumbprint: thumbprint, expiresAt: expires}
	return code, expires
}

func authInvalid(w http.ResponseWriter, reason string) {
	writeJSON(w, http.StatusUnauthorized, map[string]string{
		"_tag": "EnvironmentAuthInvalidError", "code": "auth_invalid", "reason": reason, "traceId": randomToken(8),
	})
}

func dpopInvalid(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "DPoP")
	writeJSON(w, http.StatusUnauthorized, map[string]string{
		"_tag": "EnvironmentAuthInvalidError", "code": "auth_invalid", "reason": "invalid_credential",
		"dpopFailureReason": "invalid_proof", "traceId": randomToken(8),
	})
}

func noStore(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
}

func (s *Server) token(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil || r.PostForm.Get("subject_token_type") != bootstrapTokenType {
		authInvalid(w, "invalid_credential")
		return
	}
	noStore(w)
	code := strings.ToUpper(strings.TrimSpace(r.PostForm.Get("subject_token")))
	now := time.Now()

	s.mu.Lock()
	pairingExpiry, pairing := s.codes[code]
	credential, connect := s.connectCodes[code]
	s.mu.Unlock()

	switch {
	case pairing:
		s.mu.Lock()
		delete(s.codes, code)
		s.mu.Unlock()
		if now.After(pairingExpiry) {
			authInvalid(w, "invalid_credential")
			return
		}
		s.pairClient(w, r)
	case connect:
		// The device must prove the key the credential was minted for. Its proof is not
		// recorded: the credential itself is single use.
		proof, err := verifyDPoP(r.Header.Get("DPoP"), r.Method, requestURL(r), now, credential.thumbprint, "")
		if err != nil {
			dpopInvalid(w)
			return
		}
		s.mu.Lock()
		_, still := s.connectCodes[code]
		delete(s.connectCodes, code)
		s.mu.Unlock()
		if !still || now.After(credential.expiresAt) {
			authInvalid(w, "invalid_credential")
			return
		}
		token := randomToken(32)
		session := &connectSession{id: newUUID(), thumbprint: proof.thumbprint, expiresAt: now.Add(connectSessionTTL)}
		s.mu.Lock()
		for t, old := range s.sessions {
			if now.After(old.expiresAt) {
				delete(s.sessions, t)
			}
		}
		s.sessions[token] = session
		s.mu.Unlock()
		s.log.Info("a device connected through T3 Connect")
		writeJSON(w, http.StatusOK, t3.AccessToken{
			AccessToken: token, IssuedTokenType: accessTokenType, TokenType: "DPoP",
			ExpiresIn: connectSessionTTL.Seconds(), Scope: strings.Join(connectPermissions, " "),
		})
	default:
		authInvalid(w, "invalid_credential")
	}
}

func (s *Server) pairClient(w http.ResponseWriter, r *http.Request) {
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
		ExpiresIn: pairedTokenLifetime.Seconds(), Scope: strings.Join(pairedPermissions, " "),
	})
}

// authenticate reads the caller of an HTTP request: a paired client's bearer token, or a
// T3 Connect DPoP session with a fresh proof of its key.
func (s *Server) authenticate(r *http.Request) (grant, bool) {
	header := r.Header.Get("Authorization")
	if token, ok := cutScheme(header, "Bearer"); ok {
		if s.hub.store.KnowsToken(token) {
			return grant{permissions: pairedPermissions, method: "bearer-access-token"}, true
		}
		return grant{}, false
	}
	token, ok := cutScheme(header, "DPoP")
	if !ok {
		return grant{}, false
	}
	now := time.Now()
	s.mu.Lock()
	session, known := s.sessions[token]
	s.mu.Unlock()
	if !known || now.After(session.expiresAt) {
		return grant{}, false
	}
	proof, err := verifyDPoP(r.Header.Get("DPoP"), r.Method, requestURL(r), now, session.thumbprint, token)
	if err != nil || !s.dpopReplay.consume(proof.thumbprint, proof.jti, now) {
		return grant{}, false
	}
	return grant{
		permissions: connectPermissions, method: "dpop-access-token",
		thumbprint: session.thumbprint, sessionID: session.id, expiresAt: session.expiresAt,
	}, true
}

func cutScheme(header, scheme string) (string, bool) {
	if len(header) <= len(scheme)+1 || !strings.EqualFold(header[:len(scheme)+1], scheme+" ") {
		return "", false
	}
	token := strings.TrimSpace(header[len(scheme)+1:])
	return token, token != ""
}

func (s *Server) session(w http.ResponseWriter, r *http.Request) {
	state := t3.AuthSession{Auth: s.authDescriptor()}
	if g, ok := s.authenticate(r); ok {
		state.Authenticated = true
		state.Permissions = g.permissions
		for _, p := range g.permissions {
			if slices.Contains(legacyScopes, p) {
				state.Scopes = append(state.Scopes, p)
			}
		}
		state.SessionMethod = g.method
		state.SessionID = g.sessionID
		if !g.expiresAt.IsZero() {
			state.ExpiresAt = g.expiresAt.UTC().Format(time.RFC3339Nano)
		}
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) ticket(w http.ResponseWriter, r *http.Request) {
	g, ok := s.authenticate(r)
	if !ok {
		authInvalid(w, "invalid_credential")
		return
	}
	noStore(w)
	ticket := randomToken(24)
	entry := wsTicket{expiresAt: time.Now().Add(ticketTTL)}
	// Only the RPC socket's ticket is bound to the key; media tickets are shared by many
	// requests, each of which would need its own proof.
	if r.PathValue("use") == "rpc" {
		entry.thumbprint = g.thumbprint
	}
	s.mu.Lock()
	s.tickets[ticket] = entry
	for t, e := range s.tickets {
		if time.Now().After(e.expiresAt) {
			delete(s.tickets, t)
		}
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, t3.WebSocketTicket{Ticket: ticket, ExpiresAt: entry.expiresAt.UTC().Format(time.RFC3339Nano)})
}

// spendTicket checks a WebSocket upgrade's ticket. A ticket bound to a DPoP key needs a proof
// for the upgrade, which travels in the query since browsers cannot set socket headers.
func (s *Server) spendTicket(r *http.Request) bool {
	ticket := r.URL.Query().Get("wsTicket")
	s.mu.Lock()
	entry, ok := s.tickets[ticket]
	delete(s.tickets, ticket)
	s.mu.Unlock()
	now := time.Now()
	if !ok || now.After(entry.expiresAt) {
		return false
	}
	if entry.thumbprint == "" {
		return true
	}
	proof := firstNonEmpty(r.Header.Get("DPoP"), r.URL.Query().Get("dpop"))
	verified, err := verifyDPoP(proof, http.MethodGet, requestURL(r), now, entry.thumbprint, ticket)
	return err == nil && s.dpopReplay.consume(verified.thumbprint, verified.jti, now)
}

// requirePermission authenticates a request and checks one permission, answering the client
// itself when either fails.
func (s *Server) requirePermission(w http.ResponseWriter, r *http.Request, permission string) (grant, bool) {
	g, ok := s.authenticate(r)
	if !ok {
		authInvalid(w, "invalid_credential")
		return grant{}, false
	}
	if !g.can(permission) {
		// T3's own server names relay:write as the legacy scope for relay:configure.
		legacy := permission
		if permission == "relay:configure" {
			legacy = "relay:write"
		}
		writeJSON(w, http.StatusForbidden, map[string]string{
			"_tag": "EnvironmentScopeRequiredError", "code": "insufficient_scope",
			"requiredScope": legacy, "requiredPermission": permission, "traceId": randomToken(8),
		})
		return grant{}, false
	}
	return g, true
}
