package dlq

import (
	"math"
	"sort"
	"sync"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

type BackoffStrategy uint8

const (
	BackoffFixed       BackoffStrategy = 0
	BackoffLinear      BackoffStrategy = 1
	BackoffExponential BackoffStrategy = 2
	BackoffJittered    BackoffStrategy = 3
)

type RetryPolicy struct {
	MaxRetries      int
	InitialBackoff  time.Duration
	MaxBackoff      time.Duration
	Multiplier      float64
	Strategy        BackoffStrategy
}

func DefaultRetryPolicy() *RetryPolicy {
	return &RetryPolicy{
		MaxRetries:     5,
		InitialBackoff: time.Second,
		MaxBackoff:     5 * time.Minute,
		Multiplier:     2.0,
		Strategy:       BackoffExponential,
	}
}

func (p *RetryPolicy) NextBackoff(attempt int) time.Duration {
	if attempt <= 0 {
		return p.InitialBackoff
	}

	var delay time.Duration

	switch p.Strategy {
	case BackoffFixed:
		delay = p.InitialBackoff

	case BackoffLinear:
		delay = p.InitialBackoff * time.Duration(attempt+1)

	case BackoffExponential:
		mult := math.Pow(p.Multiplier, float64(attempt))
		delay = time.Duration(float64(p.InitialBackoff) * mult)

	case BackoffJittered:
		mult := math.Pow(p.Multiplier, float64(attempt))
		base := time.Duration(float64(p.InitialBackoff) * mult)
		jitter := time.Duration(float64(base) * 0.3 * jitterFactor(attempt))
		delay = base + jitter

	default:
		delay = p.InitialBackoff
	}

	if delay > p.MaxBackoff {
		delay = p.MaxBackoff
	}

	return delay
}

func (p *RetryPolicy) ShouldRetry(msg *message.Message) bool {
	return msg.Attempts < p.MaxRetries
}

func (p *RetryPolicy) PrepareRetry(msg *message.Message) *message.Message {
	clone := msg.Clone()
	clone.Attempts++
	clone.Status = message.StatusPending

	backoff := p.NextBackoff(clone.Attempts)
	clone.DeliverAt = time.Now().Add(backoff)

	return clone
}

// Deterministic jitter based on attempt number (avoids random import)
func jitterFactor(attempt int) float64 {
	x := float64(attempt*2654435761) / float64(1<<32)
	return x - math.Floor(x)
}

type RetryManager struct {
	mu       sync.Mutex
	policy   *RetryPolicy
	pending  []*RetryEntry
	dlq      *DeadLetterQueue
}

type RetryEntry struct {
	Message  *message.Message
	NextTry  time.Time
	Attempt  int
}

func NewRetryManager(policy *RetryPolicy, dlq *DeadLetterQueue) *RetryManager {
	return &RetryManager{
		policy:  policy,
		pending: make([]*RetryEntry, 0),
		dlq:     dlq,
	}
}

func (rm *RetryManager) Submit(msg *message.Message, reason string) {
	rm.mu.Lock()
	defer rm.mu.Unlock()

	if !rm.policy.ShouldRetry(msg) {
		rm.dlq.Add(msg, reason, "max retries exceeded")
		return
	}

	retryMsg := rm.policy.PrepareRetry(msg)
	entry := &RetryEntry{
		Message: retryMsg,
		NextTry: retryMsg.DeliverAt,
		Attempt: retryMsg.Attempts,
	}

	rm.insertSorted(entry)
}

func (rm *RetryManager) PollReady() []*message.Message {
	rm.mu.Lock()
	defer rm.mu.Unlock()

	if len(rm.pending) == 0 {
		return nil
	}

	now := time.Now()

	cutoff := sort.Search(len(rm.pending), func(i int) bool {
		return rm.pending[i].NextTry.After(now)
	})

	if cutoff == 0 {
		return nil
	}

	ready := make([]*message.Message, cutoff)
	for i := 0; i < cutoff; i++ {
		ready[i] = rm.pending[i].Message
	}
	rm.pending = rm.pending[cutoff:]
	return ready
}

func (rm *RetryManager) PendingCount() int {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	return len(rm.pending)
}

func (rm *RetryManager) Cancel(msgID string) bool {
	rm.mu.Lock()
	defer rm.mu.Unlock()

	for i, entry := range rm.pending {
		if entry.Message.ID == msgID {
			rm.pending = append(rm.pending[:i], rm.pending[i+1:]...)
			return true
		}
	}
	return false
}

func (rm *RetryManager) insertSorted(entry *RetryEntry) {
	pos := len(rm.pending)
	for i, e := range rm.pending {
		if entry.NextTry.Before(e.NextTry) {
			pos = i
			break
		}
	}

	rm.pending = append(rm.pending, nil)
	copy(rm.pending[pos+1:], rm.pending[pos:])
	rm.pending[pos] = entry
}