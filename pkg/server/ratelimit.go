package server

import (
	"sync"
	"time"
)

// TokenBucket implements a token bucket rate limiter.
type TokenBucket struct {
	mu         sync.Mutex
	rate       float64 // tokens per second
	maxTokens  float64
	tokens     float64
	lastRefill time.Time
}

// NewTokenBucket creates a token bucket with the given rate and burst capacity.
func NewTokenBucket(rate float64, maxTokens int) *TokenBucket {
	return &TokenBucket{
		rate:       rate,
		maxTokens:  float64(maxTokens),
		tokens:     float64(maxTokens),
		lastRefill: time.Now(),
	}
}

// Allow checks if a request is allowed (consumes one token).
func (tb *TokenBucket) Allow() bool {
	return tb.AllowN(1)
}

// AllowN checks if n tokens are available and consumes them.
func (tb *TokenBucket) AllowN(n int) bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill()

	needed := float64(n)
	if tb.tokens >= needed {
		tb.tokens -= needed
		return true
	}
	return false
}

// Available returns the current number of available tokens.
func (tb *TokenBucket) Available() int {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill()
	return int(tb.tokens)
}

// Reset refills the bucket to maximum capacity.
func (tb *TokenBucket) Reset() {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.tokens = tb.maxTokens
	tb.lastRefill = time.Now()
}

func (tb *TokenBucket) refill() {
	now := time.Now()
	elapsed := now.Sub(tb.lastRefill).Seconds()
	tb.lastRefill = now

	tb.tokens += elapsed * tb.rate
	if tb.tokens > tb.maxTokens {
		tb.tokens = tb.maxTokens
	}
}

// RateLimiterManager manages per-connection rate limiters.
type RateLimiterManager struct {
	mu       sync.RWMutex
	limiters map[string]*TokenBucket
	rate     float64
	burst    int
}

// NewRateLimiterManager creates a manager with default rate settings.
func NewRateLimiterManager(rate float64, burst int) *RateLimiterManager {
	return &RateLimiterManager{
		limiters: make(map[string]*TokenBucket),
		rate:     rate,
		burst:    burst,
	}
}

// GetLimiter returns (or creates) a rate limiter for a connection ID.
func (m *RateLimiterManager) GetLimiter(connID string) *TokenBucket {
	m.mu.Lock()
	defer m.mu.Unlock()

	if tb, ok := m.limiters[connID]; ok {
		return tb
	}

	tb := NewTokenBucket(m.rate, m.burst)
	m.limiters[connID] = tb
	return tb
}

// RemoveLimiter removes the rate limiter for a connection.
func (m *RateLimiterManager) RemoveLimiter(connID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.limiters, connID)
}

// Count returns the number of active limiters.
func (m *RateLimiterManager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.limiters)
}