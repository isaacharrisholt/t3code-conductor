package gateway

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// DPoP proofs (RFC 9449) as T3 Code's clients make them: an ES256 JWT whose header carries the
// client's P-256 public key, signed over the request's method and URL. T3 Connect sessions
// are bound to that key, so every request must prove it. Mirrors T3's packages/shared/src/dpop.ts.

const dpopMaxSkew = 300 * time.Second

var errDPoP = errors.New("invalid DPoP proof")

type dpopJWK struct {
	Kty string `json:"kty"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
	D   string `json:"d,omitempty"`
}

// thumbprint is the RFC 7638 thumbprint: SHA-256 of the key's required members in key order.
func (k dpopJWK) thumbprint() string {
	canonical, _ := json.Marshal(struct {
		Crv string `json:"crv"`
		Kty string `json:"kty"`
		X   string `json:"x"`
		Y   string `json:"y"`
	}{k.Crv, k.Kty, k.X, k.Y})
	sum := sha256.Sum256(canonical)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// accessTokenHash is the `ath` claim a proof carries for a bound token.
func accessTokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

type dpopProof struct {
	thumbprint string
	jti        string
}

// verifyDPoP checks a proof for a request. An empty expectedThumbprint accepts any key; an
// empty token skips the `ath` check.
func verifyDPoP(proof, method, requestURL string, now time.Time, expectedThumbprint, token string) (dpopProof, error) {
	parts := strings.Split(strings.TrimSpace(proof), ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return dpopProof{}, errDPoP
	}
	var header struct {
		Typ string  `json:"typ"`
		Alg string  `json:"alg"`
		JWK dpopJWK `json:"jwk"`
	}
	var claims struct {
		Htm string `json:"htm"`
		Htu string `json:"htu"`
		Jti string `json:"jti"`
		Iat *int64 `json:"iat"`
		Ath string `json:"ath"`
	}
	if decodeSegment(parts[0], &header) != nil || decodeSegment(parts[1], &claims) != nil {
		return dpopProof{}, errDPoP
	}
	if header.Typ != "dpop+jwt" || header.Alg != "ES256" || header.JWK.Kty != "EC" || header.JWK.Crv != "P-256" ||
		header.JWK.D != "" || claims.Htm == "" || claims.Htu == "" || claims.Jti == "" || claims.Iat == nil {
		return dpopProof{}, errDPoP
	}
	thumbprint := header.JWK.thumbprint()
	if expectedThumbprint != "" && thumbprint != expectedThumbprint {
		return dpopProof{}, errDPoP
	}
	if !strings.EqualFold(claims.Htm, method) || claims.Htu != normalizeHtu(requestURL) {
		return dpopProof{}, errDPoP
	}
	if token != "" && claims.Ath != accessTokenHash(token) {
		return dpopProof{}, errDPoP
	}
	key, err := p256Key(header.JWK)
	if err != nil {
		return dpopProof{}, errDPoP
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(signature) != 64 {
		return dpopProof{}, errDPoP
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	r, s := new(big.Int).SetBytes(signature[:32]), new(big.Int).SetBytes(signature[32:])
	if !ecdsa.Verify(key, digest[:], r, s) {
		return dpopProof{}, errDPoP
	}
	if delta := now.Sub(time.Unix(*claims.Iat, 0)); delta > dpopMaxSkew || delta < -dpopMaxSkew {
		return dpopProof{}, errDPoP
	}
	return dpopProof{thumbprint: thumbprint, jti: claims.Jti}, nil
}

func decodeSegment(segment string, into any) error {
	raw, err := base64.RawURLEncoding.DecodeString(segment)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, into)
}

func p256Key(jwk dpopJWK) (*ecdsa.PublicKey, error) {
	x, errX := base64.RawURLEncoding.DecodeString(jwk.X)
	y, errY := base64.RawURLEncoding.DecodeString(jwk.Y)
	if errX != nil || errY != nil || len(x) != 32 || len(y) != 32 {
		return nil, errDPoP
	}
	key := &ecdsa.PublicKey{Curve: elliptic.P256(), X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}
	if !key.Curve.IsOnCurve(key.X, key.Y) {
		return nil, errDPoP
	}
	return key, nil
}

// normalizeHtu drops the query and fragment, as the client does before signing.
func normalizeHtu(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	u.RawQuery, u.Fragment, u.ForceQuery = "", "", false
	return u.String()
}

// requestURL is the URL the client called. A TLS-terminating proxy in front of the gateway,
// such as T3 Connect's tunnel, says so with X-Forwarded-Proto.
func requestURL(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil || r.Header.Get("X-Forwarded-Proto") == "https" {
		scheme = "https"
	}
	return scheme + "://" + r.Host + r.URL.RequestURI()
}

// replayGuard remembers proof ids long enough that a proof cannot be used twice.
type replayGuard struct {
	mu   sync.Mutex
	seen map[string]time.Time
}

func (g *replayGuard) consume(thumbprint, jti string, now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.seen == nil {
		g.seen = map[string]time.Time{}
	}
	for k, at := range g.seen {
		if now.Sub(at) > 2*dpopMaxSkew {
			delete(g.seen, k)
		}
	}
	key := thumbprint + ":" + jti
	if _, used := g.seen[key]; used {
		return false
	}
	g.seen[key] = now
	return true
}
