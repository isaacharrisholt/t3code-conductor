package gateway

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"strings"
	"time"
)

// T3 Connect's signed messages are compact EdDSA JWSs with an operation-specific `typ`
// (T3's packages/shared/src/relayJwt.ts). The environment signs with its own Ed25519 key; the
// relay signs with the key it hands over when the environment is linked.
const (
	typLinkProof      = "t3-env-link+jwt"
	typMintRequest    = "t3-cloud-mint+jwt"
	typHealthRequest  = "t3-cloud-health+jwt"
	typMintResponse   = "t3-env-mint+jwt"
	typHealthResponse = "t3-env-health+jwt"
	typTunnelRecovery = "t3-env-managed-tunnel-recovery+jwt"

	relayMaxTokenAge   = 5 * time.Minute
	relayClockSkew     = 60 * time.Second
	relayProofLifetime = 300 // seconds
)

var errRelayJWT = errors.New("invalid relay JWT")

// newSigningKeyPEM makes the environment's Ed25519 key, as PKCS#8 and SPKI PEM.
func newSigningKeyPEM() (privatePEM, publicPEM string, err error) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", "", err
	}
	privateDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return "", "", err
	}
	publicDER, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		return "", "", err
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateDER})),
		string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicDER})), nil
}

// normalizePEM undoes escaped newlines and outer whitespace, as T3's key import helpers do.
func normalizePEM(value string) string {
	return strings.TrimSpace(strings.ReplaceAll(value, `\n`, "\n"))
}

func parsePrivateKey(privatePEM string) (ed25519.PrivateKey, error) {
	block, _ := pem.Decode([]byte(normalizePEM(privatePEM)))
	if block == nil {
		return nil, errRelayJWT
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	private, ok := key.(ed25519.PrivateKey)
	if !ok {
		return nil, errRelayJWT
	}
	return private, nil
}

func parsePublicKey(publicPEM string) (ed25519.PublicKey, error) {
	block, _ := pem.Decode([]byte(normalizePEM(publicPEM)))
	if block == nil {
		return nil, errRelayJWT
	}
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	public, ok := key.(ed25519.PublicKey)
	if !ok {
		return nil, errRelayJWT
	}
	return public, nil
}

func signJWT(key ed25519.PrivateKey, typ string, payload any) (string, error) {
	header, err := json.Marshal(map[string]string{"alg": "EdDSA", "typ": typ})
	if err != nil {
		return "", err
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	input := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(body)
	signature := ed25519.Sign(key, []byte(input))
	return input + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

// relayClaims are the claims every relay request carries.
type relayClaims struct {
	Iss           string   `json:"iss"`
	Aud           string   `json:"aud"`
	Sub           string   `json:"sub"`
	Jti           string   `json:"jti"`
	Iat           int64    `json:"iat"`
	Exp           int64    `json:"exp"`
	EnvironmentID string   `json:"environmentId"`
	Nonce         string   `json:"nonce"`
	Scope         []string `json:"scope"`
	// Mint requests only.
	ClientProofKeyThumbprint string `json:"clientProofKeyThumbprint"`
	Cnf                      *struct {
		Jkt string `json:"jkt"`
	} `json:"cnf"`
}

// verifyRelayRequest checks a relay request for one operation, as T3's server does: the
// relay's signature and `typ`, its issuer and audience, a bounded lifetime, the linked
// account and environment, and exactly the one scope the operation needs.
func verifyRelayRequest(token string, key ed25519.PublicKey, typ, issuer, environmentID, cloudUserID, scope string, now time.Time) (relayClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return relayClaims{}, errRelayJWT
	}
	var header struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}
	var claims relayClaims
	if decodeSegment(parts[0], &header) != nil || decodeSegment(parts[1], &claims) != nil {
		return relayClaims{}, errRelayJWT
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || header.Alg != "EdDSA" || header.Typ != typ || !ed25519.Verify(key, []byte(parts[0]+"."+parts[1]), signature) {
		return relayClaims{}, errRelayJWT
	}
	nowS := now.Unix()
	skew := int64(relayClockSkew.Seconds())
	switch {
	case claims.Iss != normalizeIssuer(issuer), claims.Aud != "t3-env:"+environmentID,
		claims.EnvironmentID != environmentID, claims.Sub != cloudUserID,
		claims.Jti == "", claims.Nonce == "",
		claims.Exp <= claims.Iat, claims.Exp-claims.Iat > relayProofLifetime,
		claims.Iat > nowS+skew, claims.Exp+skew < nowS,
		nowS-claims.Iat > int64(relayMaxTokenAge.Seconds())+skew,
		len(claims.Scope) != 1 || claims.Scope[0] != scope:
		return relayClaims{}, errRelayJWT
	}
	return claims, nil
}

// normalizeIssuer trims a relay issuer and its trailing slashes.
func normalizeIssuer(issuer string) string {
	return strings.TrimRight(strings.TrimSpace(issuer), "/")
}

// jwtIssuedAt reads a JWT's iat without verifying it; the link challenge lends its clock.
func jwtIssuedAt(token string) (int64, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return 0, false
	}
	var claims struct {
		Iat int64 `json:"iat"`
	}
	if decodeSegment(parts[1], &claims) != nil || claims.Iat <= 0 {
		return 0, false
	}
	return claims.Iat, true
}
