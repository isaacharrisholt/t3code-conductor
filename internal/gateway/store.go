package gateway

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// Store is the little the gateway keeps itself. Conductor holds everything else.
type Store struct {
	path string
	mu   sync.Mutex
	data storeData
}

type storeData struct {
	// Stable across restarts, so clients keep recognising the environment.
	EnvironmentID string         `json:"environmentId"`
	Clients       []PairedClient `json:"clients"`
	// When a T3 client last opened each thread, for unread state.
	Visits map[string]string `json:"visits"`
	// Where T3 placed each pinned thread among the pins. Conductor pins workspaces but keeps no
	// order, so the order lives here; whether a thread is pinned comes from Conductor.
	PinOrder map[string]string `json:"pinOrder,omitempty"`
	// Sessions Conductor opened with a new workspace, which the gateway archived and never shows.
	Skipped []string `json:"skippedSessions,omitempty"`
	// The environment's T3 Connect identity. Kept across relinks: the relay refuses a linked
	// environment that comes back with another key.
	SigningKey *SigningKey `json:"signingKey,omitempty"`
	// Set while the environment is linked to T3 Connect.
	Connect *ConnectLink `json:"connect,omitempty"`
	// T3 Code's settings, as clients patched them: model favourites and other preferences.
	Settings map[string]any `json:"settings,omitempty"`
}

type SigningKey struct {
	PrivateKey string `json:"privateKey"`
	PublicKey  string `json:"publicKey"`
}

// ConnectLink is what the relay handed over when the environment was linked.
type ConnectLink struct {
	CloudUserID           string `json:"cloudUserId"`
	RelayURL              string `json:"relayUrl"`
	RelayIssuer           string `json:"relayIssuer"`
	EnvironmentCredential string `json:"environmentCredential"`
	MintPublicKey         string `json:"mintPublicKey"`
	// Nil for a link without a managed tunnel.
	Runtime                  *RuntimeConfig `json:"runtime,omitempty"`
	HoldWebhooksWhileOffline bool           `json:"holdWebhooksWhileOffline,omitempty"`
	// Set when the relay refused the environment's credential.
	Revoked bool `json:"revoked,omitempty"`
}

// RuntimeConfig is how cloudflared joins the environment's managed tunnel.
type RuntimeConfig struct {
	ProviderKind   string `json:"providerKind"`
	ConnectorToken string `json:"connectorToken"`
	TunnelID       string `json:"tunnelId,omitempty"`
	TunnelName     string `json:"tunnelName,omitempty"`
}

type PairedClient struct {
	// SHA-256 of the bearer token; the token itself is never stored.
	TokenHash string `json:"tokenHash"`
	Label     string `json:"label"`
	PairedAt  string `json:"pairedAt"`
}

func OpenStore(path string) (*Store, error) {
	s := &Store{path: path}
	raw, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, err
	default:
		if err := json.Unmarshal(raw, &s.data); err != nil {
			return nil, err
		}
		// Translate saved model preferences before the first config snapshot.
		if s.data.Settings != nil {
			s.data.Settings, err = applySettingsPatch(s.data.Settings, nil)
			if err != nil {
				return nil, err
			}
		}
	}
	if s.data.EnvironmentID == "" {
		s.data.EnvironmentID = "conductor-" + randomToken(8)
	}
	if s.data.Visits == nil {
		s.data.Visits = map[string]string{}
	}
	if s.data.PinOrder == nil {
		s.data.PinOrder = map[string]string{}
	}
	return s, s.saveLocked()
}

func (s *Store) saveLocked() error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(s.data, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *Store) EnvironmentID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data.EnvironmentID
}

// newUUID is a random (version 4) UUID; Conductor wants message ids in that form.
func newUUID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func randomToken(bytes int) string {
	b := make([]byte, bytes)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// AddClient records a newly paired client and returns its bearer token.
func (s *Store) AddClient(label, pairedAt string) (string, error) {
	token := randomToken(32)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data.Clients = append(s.data.Clients, PairedClient{TokenHash: hashToken(token), Label: label, PairedAt: pairedAt})
	return token, s.saveLocked()
}

func (s *Store) KnowsToken(token string) bool {
	hash := hashToken(token)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.data.Clients {
		if c.TokenHash == hash {
			return true
		}
	}
	return false
}

func (s *Store) Visits() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.data.Visits))
	for k, v := range s.data.Visits {
		out[k] = v
	}
	return out
}

func (s *Store) PinOrder() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.data.PinOrder))
	for k, v := range s.data.PinOrder {
		out[k] = v
	}
	return out
}

// SetPinOrder places a thread among the pins; an empty key forgets its place.
func (s *Store) SetPinOrder(threadID, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key == "" {
		delete(s.data.PinOrder, threadID)
	} else {
		s.data.PinOrder[threadID] = key
	}
	return s.saveLocked()
}

// Visit moves a thread's read watermark forward. An older visit changes nothing: a client
// whose copy of the thread lags behind sends one, and it must not unread what was seen.
func (s *Store) Visit(threadID, at string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := later(s.data.Visits[threadID], at)
	if next == s.data.Visits[threadID] {
		return nil
	}
	s.data.Visits[threadID] = next
	return s.saveLocked()
}

// RewindVisit sets a thread's read watermark, earlier or not, for Mark unread.
func (s *Store) RewindVisit(threadID, at string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data.Visits[threadID] = at
	return s.saveLocked()
}

func (s *Store) Skip(sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data.Skipped = append(s.data.Skipped, sessionID)
	return s.saveLocked()
}

func (s *Store) Skipped(sessionID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range s.data.Skipped {
		if id == sessionID {
			return true
		}
	}
	return false
}

// Key returns the environment's Connect signing key, making it the first time.
func (s *Store) Key() (SigningKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data.SigningKey == nil {
		private, public, err := newSigningKeyPEM()
		if err != nil {
			return SigningKey{}, err
		}
		s.data.SigningKey = &SigningKey{PrivateKey: private, PublicKey: public}
		if err := s.saveLocked(); err != nil {
			s.data.SigningKey = nil
			return SigningKey{}, err
		}
	}
	return *s.data.SigningKey, nil
}

// ConnectLink returns a copy of the link, or nil when the environment is not linked.
func (s *Store) ConnectLink() *ConnectLink {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data.Connect == nil {
		return nil
	}
	link := *s.data.Connect
	if link.Runtime != nil {
		runtime := *link.Runtime
		link.Runtime = &runtime
	}
	return &link
}

// UpdateConnectLink changes the link under the store's lock; change may set it to nil.
func (s *Store) UpdateConnectLink(change func(link **ConnectLink)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(&s.data.Connect)
	return s.saveLocked()
}

// Settings returns a copy of the stored T3 settings.
func (s *Store) Settings() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneJSON(s.data.Settings)
}

// UpdateSettings changes the stored settings under the store's lock.
func (s *Store) UpdateSettings(change func(current map[string]any) (map[string]any, error)) (map[string]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next, err := change(cloneJSON(s.data.Settings))
	if err != nil {
		return nil, err
	}
	previous := s.data.Settings
	s.data.Settings = next
	if err := s.saveLocked(); err != nil {
		s.data.Settings = previous
		return nil, err
	}
	return cloneJSON(next), nil
}
