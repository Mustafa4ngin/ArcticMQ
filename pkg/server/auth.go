package server

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync"
	"time"
)

var (
	ErrAuthFailed      = errors.New("authentication failed")
	ErrTokenExpired    = errors.New("authentication token expired")
	ErrTokenNotFound   = errors.New("token not found")
	ErrAuthDisabled    = errors.New("authentication is disabled")
)

// Authenticator defines the interface for connection authentication.
type Authenticator interface {
	Authenticate(token string) (AuthResult, error)
	IsEnabled() bool
}

// AuthResult represents the result of an authentication attempt.
type AuthResult struct {
	Valid     bool
	ClientID  string
	Roles     []string
	ExpiresAt time.Time
}

// TokenAuth implements token-based authentication.
type TokenAuth struct {
	mu      sync.RWMutex
	tokens  map[string]*TokenInfo
	enabled bool
}

// TokenInfo stores information about an authentication token.
type TokenInfo struct {
	Hash      string
	ClientID  string
	Roles     []string
	CreatedAt time.Time
	ExpiresAt time.Time
	Revoked   bool
}

// NewTokenAuth creates a new token authenticator.
func NewTokenAuth(enabled bool) *TokenAuth {
	return &TokenAuth{
		tokens:  make(map[string]*TokenInfo),
		enabled: enabled,
	}
}

// AddToken registers a token for authentication.
func (ta *TokenAuth) AddToken(token, clientID string, roles []string, ttl time.Duration) {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	hash := hashToken(token)
	now := time.Now()
	var expiresAt time.Time
	if ttl > 0 {
		expiresAt = now.Add(ttl)
	}

	ta.tokens[hash] = &TokenInfo{
		Hash:      hash,
		ClientID:  clientID,
		Roles:     roles,
		CreatedAt: now,
		ExpiresAt: expiresAt,
	}
}

// RevokeToken invalidates a token.
func (ta *TokenAuth) RevokeToken(token string) bool {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	hash := hashToken(token)
	info, ok := ta.tokens[hash]
	if !ok {
		return false
	}
	info.Revoked = true
	return true
}

// Authenticate validates a token and returns the result.
func (ta *TokenAuth) Authenticate(token string) (AuthResult, error) {
	if !ta.enabled {
		return AuthResult{Valid: true}, nil
	}

	ta.mu.RLock()
	defer ta.mu.RUnlock()

	hash := hashToken(token)
	info, ok := ta.tokens[hash]
	if !ok {
		return AuthResult{}, ErrAuthFailed
	}

	if info.Revoked {
		return AuthResult{}, ErrAuthFailed
	}

	if !info.ExpiresAt.IsZero() && time.Now().After(info.ExpiresAt) {
		return AuthResult{}, ErrTokenExpired
	}

	return AuthResult{
		Valid:     true,
		ClientID:  info.ClientID,
		Roles:     info.Roles,
		ExpiresAt: info.ExpiresAt,
	}, nil
}

// IsEnabled returns whether authentication is enabled.
func (ta *TokenAuth) IsEnabled() bool {
	return ta.enabled
}

// TokenCount returns the number of registered tokens.
func (ta *TokenAuth) TokenCount() int {
	ta.mu.RLock()
	defer ta.mu.RUnlock()
	return len(ta.tokens)
}

// CleanExpired removes expired tokens.
func (ta *TokenAuth) CleanExpired() int {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	now := time.Now()
	cleaned := 0
	for hash, info := range ta.tokens {
		if !info.ExpiresAt.IsZero() && now.After(info.ExpiresAt) {
			delete(ta.tokens, hash)
			cleaned++
		}
	}
	return cleaned
}

func hashToken(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}