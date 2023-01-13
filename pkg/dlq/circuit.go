package dlq

import (
	"sync"
	"sync/atomic"
	"time"
)

// CircuitState represents the circuit breaker state.
type CircuitState uint8

const (
	CircuitClosed   CircuitState = 0
	CircuitOpen     CircuitState = 1
	CircuitHalfOpen CircuitState = 2
)

// CircuitBreaker protects retry operations from cascading failures.
type CircuitBreaker struct {
	mu              sync.Mutex
	state           CircuitState
	failureCount    uint64
	successCount    uint64
	failureThreshold uint64
	successThreshold uint64
	timeout         time.Duration
	lastFailure     time.Time
	lastStateChange time.Time
	onStateChange   func(from, to CircuitState)
}

// CircuitBreakerConfig configures the circuit breaker behavior.
type CircuitBreakerConfig struct {
	FailureThreshold uint64
	SuccessThreshold uint64
	Timeout          time.Duration
}

// DefaultCircuitConfig returns sensible defaults.
func DefaultCircuitConfig() CircuitBreakerConfig {
	return CircuitBreakerConfig{
		FailureThreshold: 5,
		SuccessThreshold: 3,
		Timeout:          30 * time.Second,
	}
}

// NewCircuitBreaker creates a new circuit breaker.
func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	return &CircuitBreaker{
		state:            CircuitClosed,
		failureThreshold: cfg.FailureThreshold,
		successThreshold: cfg.SuccessThreshold,
		timeout:          cfg.Timeout,
		lastStateChange:  time.Now(),
	}
}

// Allow checks if an operation is allowed.
func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case CircuitClosed:
		return true
	case CircuitOpen:
		if time.Since(cb.lastStateChange) > cb.timeout {
			cb.transitionTo(CircuitHalfOpen)
			return true
		}
		return false
	case CircuitHalfOpen:
		return true
	}
	return false
}

// RecordSuccess records a successful operation.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	atomic.AddUint64(&cb.successCount, 1)

	switch cb.state {
	case CircuitHalfOpen:
		if atomic.LoadUint64(&cb.successCount) >= cb.successThreshold {
			cb.transitionTo(CircuitClosed)
		}
	case CircuitClosed:
		atomic.StoreUint64(&cb.failureCount, 0)
	}
}

// RecordFailure records a failed operation.
func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	atomic.AddUint64(&cb.failureCount, 1)
	cb.lastFailure = time.Now()

	switch cb.state {
	case CircuitClosed:
		if atomic.LoadUint64(&cb.failureCount) >= cb.failureThreshold {
			cb.transitionTo(CircuitOpen)
		}
	case CircuitHalfOpen:
		cb.transitionTo(CircuitOpen)
	}
}

// State returns the current circuit state.
func (cb *CircuitBreaker) State() CircuitState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

// Reset resets the circuit breaker to closed state.
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.transitionTo(CircuitClosed)
	atomic.StoreUint64(&cb.failureCount, 0)
	atomic.StoreUint64(&cb.successCount, 0)
}

// SetOnStateChange sets a callback for state transitions.
func (cb *CircuitBreaker) SetOnStateChange(fn func(from, to CircuitState)) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.onStateChange = fn
}

// FailureCount returns the current failure count.
func (cb *CircuitBreaker) FailureCount() uint64 {
	return atomic.LoadUint64(&cb.failureCount)
}

// SuccessCount returns the current success count.
func (cb *CircuitBreaker) SuccessCount() uint64 {
	return atomic.LoadUint64(&cb.successCount)
}

func (cb *CircuitBreaker) transitionTo(newState CircuitState) {
	old := cb.state
	if old == newState {
		return
	}
	cb.state = newState
	cb.lastStateChange = time.Now()
	atomic.StoreUint64(&cb.failureCount, 0)
	atomic.StoreUint64(&cb.successCount, 0)

	if cb.onStateChange != nil {
		cb.onStateChange(old, newState)
	}
}

// String returns a string representation of the state.
func (s CircuitState) String() string {
	switch s {
	case CircuitClosed:
		return "closed"
	case CircuitOpen:
		return "open"
	case CircuitHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}