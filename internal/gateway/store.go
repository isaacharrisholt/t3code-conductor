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
	// Sessions Conductor opened with a new workspace, which the gateway archived and never shows.
	Skipped []string `json:"skippedSessions,omitempty"`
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
	}
	if s.data.EnvironmentID == "" {
		s.data.EnvironmentID = "conductor-" + randomToken(8)
	}
	if s.data.Visits == nil {
		s.data.Visits = map[string]string{}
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

// SetVisit records a visit; an empty time marks the thread unread.
func (s *Store) SetVisit(threadID, at string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at == "" {
		delete(s.data.Visits, threadID)
	} else {
		s.data.Visits[threadID] = at
	}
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
