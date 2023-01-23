package server

import (
	"sync"
	"sync/atomic"
	"time"
)

// ShutdownState represents the shutdown progress.
type ShutdownState uint8

const (
	ShutdownIdle      ShutdownState = 0
	ShutdownDraining  ShutdownState = 1
	ShutdownCompleted ShutdownState = 2
)

// GracefulShutdown manages orderly server shutdown with message draining.
type GracefulShutdown struct {
	mu          sync.Mutex
	state       ShutdownState
	inFlight    int64
	drainTimeout time.Duration
	onDrained   func()
	doneCh      chan struct{}
}

// NewGracefulShutdown creates a new shutdown manager.
func NewGracefulShutdown(drainTimeout time.Duration) *GracefulShutdown {
	if drainTimeout <= 0 {
		drainTimeout = 30 * time.Second
	}
	return &GracefulShutdown{
		drainTimeout: drainTimeout,
		doneCh:       make(chan struct{}),
	}
}

// TrackRequest increments the in-flight counter.
func (gs *GracefulShutdown) TrackRequest() bool {
	gs.mu.Lock()
	if gs.state != ShutdownIdle {
		gs.mu.Unlock()
		return false
	}
	gs.mu.Unlock()

	atomic.AddInt64(&gs.inFlight, 1)
	return true
}

// FinishRequest decrements the in-flight counter.
func (gs *GracefulShutdown) FinishRequest() {
	current := atomic.AddInt64(&gs.inFlight, -1)
	if current <= 0 && gs.IsDraining() {
		gs.mu.Lock()
		gs.state = ShutdownCompleted
		gs.mu.Unlock()

		select {
		case gs.doneCh <- struct{}{}:
		default:
		}
	}
}

// Shutdown initiates graceful shutdown and waits for drain completion.
func (gs *GracefulShutdown) Shutdown() bool {
	gs.mu.Lock()
	if gs.state != ShutdownIdle {
		gs.mu.Unlock()
		return false
	}
	gs.state = ShutdownDraining
	gs.mu.Unlock()

	// Check if already drained
	if atomic.LoadInt64(&gs.inFlight) <= 0 {
		gs.mu.Lock()
		gs.state = ShutdownCompleted
		gs.mu.Unlock()
		if gs.onDrained != nil {
			gs.onDrained()
		}
		return true
	}

	// Wait with timeout
	timer := time.NewTimer(gs.drainTimeout)
	defer timer.Stop()

	select {
	case <-gs.doneCh:
		if gs.onDrained != nil {
			gs.onDrained()
		}
		return true
	case <-timer.C:
		gs.mu.Lock()
		gs.state = ShutdownCompleted
		gs.mu.Unlock()
		return false
	}
}

// IsDraining returns true if shutdown is in progress.
func (gs *GracefulShutdown) IsDraining() bool {
	gs.mu.Lock()
	defer gs.mu.Unlock()
	return gs.state == ShutdownDraining
}

// IsCompleted returns true if shutdown is complete.
func (gs *GracefulShutdown) IsCompleted() bool {
	gs.mu.Lock()
	defer gs.mu.Unlock()
	return gs.state == ShutdownCompleted
}

// InFlight returns the number of in-flight requests.
func (gs *GracefulShutdown) InFlight() int64 {
	return atomic.LoadInt64(&gs.inFlight)
}

// SetOnDrained sets a callback for when draining completes.
func (gs *GracefulShutdown) SetOnDrained(fn func()) {
	gs.mu.Lock()
	defer gs.mu.Unlock()
	gs.onDrained = fn
}

// State returns the current shutdown state.
func (gs *GracefulShutdown) State() ShutdownState {
	gs.mu.Lock()
	defer gs.mu.Unlock()
	return gs.state
}