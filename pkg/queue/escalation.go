package queue

import (
	"sync"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

// PriorityEscalator bumps the priority of messages that have waited too long.
type PriorityEscalator struct {
	mu        sync.Mutex
	threshold time.Duration
	maxPrio   message.Priority
	stats     EscalationStats
}

// EscalationStats tracks escalation metrics.
type EscalationStats struct {
	TotalScans     uint64
	TotalEscalated uint64
}

// NewPriorityEscalator creates an escalator with the given age threshold.
func NewPriorityEscalator(threshold time.Duration, maxPrio message.Priority) *PriorityEscalator {
	if threshold <= 0 {
		threshold = 5 * time.Minute
	}
	return &PriorityEscalator{
		threshold: threshold,
		maxPrio:   maxPrio,
	}
}

// EscalateFIFO escalates priorities in a FIFO queue.
func (pe *PriorityEscalator) EscalateFIFO(q *FIFOQueue) int {
	pe.mu.Lock()
	defer pe.mu.Unlock()

	q.mu.Lock()
	defer q.mu.Unlock()

	pe.stats.TotalScans++
	escalated := 0
	now := time.Now()

	// Iterate through items in the circular buffer
	for i := 0; i < q.count; i++ {
		idx := (q.head + i) % q.capacity
		msg := q.items[idx]
		if msg == nil {
			continue
		}

		age := now.Sub(msg.CreatedAt)
		if age > pe.threshold && msg.Priority < pe.maxPrio {
			msg.Priority++
			escalated++
		}
	}

	pe.stats.TotalEscalated += uint64(escalated)
	return escalated
}

// EscalateMessages escalates priorities in a slice of messages.
func (pe *PriorityEscalator) EscalateMessages(msgs []*message.Message) int {
	pe.mu.Lock()
	defer pe.mu.Unlock()

	pe.stats.TotalScans++
	escalated := 0
	now := time.Now()

	for _, msg := range msgs {
		if msg == nil {
			continue
		}

		age := now.Sub(msg.CreatedAt)
		if age > pe.threshold && msg.Priority < pe.maxPrio {
			msg.Priority++
			escalated++
		}
	}

	pe.stats.TotalEscalated += uint64(escalated)
	return escalated
}

// ShouldEscalate checks if a single message should be escalated.
func (pe *PriorityEscalator) ShouldEscalate(msg *message.Message) bool {
	if msg == nil {
		return false
	}
	return time.Since(msg.CreatedAt) > pe.threshold && msg.Priority < pe.maxPrio
}

// Stats returns escalation statistics.
func (pe *PriorityEscalator) Stats() EscalationStats {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	return pe.stats
}

// Threshold returns the current escalation threshold.
func (pe *PriorityEscalator) Threshold() time.Duration {
	return pe.threshold
}

// SetThreshold updates the escalation threshold.
func (pe *PriorityEscalator) SetThreshold(d time.Duration) {
	pe.mu.Lock()
	defer pe.mu.Unlock()
	pe.threshold = d
}