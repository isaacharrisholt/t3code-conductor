package gateway

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"
)

// dpopClient makes proofs the way T3 Code's clients do.
type dpopClient struct {
	key *ecdsa.PrivateKey
	n   int
}

func newDPoPClient(t *testing.T) *dpopClient {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &dpopClient{key: key}
}

func (c *dpopClient) jwk() dpopJWK {
	b, _ := c.key.PublicKey.Bytes() // 0x04 || X || Y
	return dpopJWK{Kty: "EC", Crv: "P-256", X: base64.RawURLEncoding.EncodeToString(b[1:33]), Y: base64.RawURLEncoding.EncodeToString(b[33:])}
}

func (c *dpopClient) proof(t *testing.T, method, url, token string, iat time.Time) string {
	t.Helper()
	c.n++
	header, _ := json.Marshal(map[string]any{"typ": "dpop+jwt", "alg": "ES256", "jwk": c.jwk()})
	claims := map[string]any{"htm": method, "htu": url, "jti": "jti-" + string(rune('a'+c.n)), "iat": iat.Unix()}
	if token != "" {
		claims["ath"] = accessTokenHash(token)
	}
	payload, _ := json.Marshal(claims)
	input := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	digest := sha256.Sum256([]byte(input))
	r, s, err := ecdsa.Sign(rand.Reader, c.key, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestDPoPProofs(t *testing.T) {
	now := time.Now()
	client := newDPoPClient(t)
	other := newDPoPClient(t)
	const url = "https://env.example/api/auth/session"
	good := client.proof(t, "GET", url, "token", now)

	got, err := verifyDPoP(good, "GET", url+"?x=1", now, client.jwk().thumbprint(), "token")
	if err != nil || got.thumbprint != client.jwk().thumbprint() {
		t.Fatalf("a good proof failed: %v", err)
	}
	for name, check := range map[string]func() error{
		"another key": func() error {
			_, err := verifyDPoP(good, "GET", url, now, other.jwk().thumbprint(), "token")
			return err
		},
		"another method": func() error { _, err := verifyDPoP(good, "POST", url, now, "", "token"); return err },
		"another URL": func() error {
			_, err := verifyDPoP(good, "GET", "https://env.example/oauth/token", now, "", "token")
			return err
		},
		"another token": func() error { _, err := verifyDPoP(good, "GET", url, now, "", "other"); return err },
		"too old": func() error {
			_, err := verifyDPoP(client.proof(t, "GET", url, "", now.Add(-10*time.Minute)), "GET", url, now, "", "")
			return err
		},
		"tampered": func() error {
			_, err := verifyDPoP(good[:len(good)-4]+"AAAA", "GET", url, now, "", "token")
			return err
		},
	} {
		if check() == nil {
			t.Errorf("a proof with %s was accepted", name)
		}
	}

	var guard replayGuard
	if !guard.consume(got.thumbprint, got.jti, now) || guard.consume(got.thumbprint, got.jti, now) {
		t.Fatal("a proof id must work exactly once")
	}
}
