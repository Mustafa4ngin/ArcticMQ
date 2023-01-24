package broker

import (
	"sync"
	"sync/atomic"
	"time"
)

// RetentionPolicy defines retention limits for a topic.
type RetentionPolicy struct {
	MaxBytes    int64         // maximum total bytes to retain (0 = unlimited)
	MaxMessages int64         // maximum number of messages (0 = unlimited)
	MaxAge      time.Duration // maximum age of messages (0 = unlimited)
}

// DefaultRetentionPolicy returns a policy with reasonable defaults.
func DefaultRetentionPolicy() RetentionPolicy {
	return RetentionPolicy{
		MaxBytes:    1 << 30, // 1 GB
		MaxMessages: 1000000,
		MaxAge:      7 * 24 * time.Hour, // 7 days
	}
}

// RetentionEnforcer manages retention policy enforcement for topics.
type RetentionEnforcer struct {
	mu       sync.RWMutex
	policies map[string]RetentionPolicy
	stats    RetentionStats
}

// RetentionStats tracks retention enforcement metrics.
type RetentionStats struct {
	TotalEnforced    uint64
	MessagesRemoved  uint64
	BytesReclaimed   uint64
	LastEnforcedAt   time.Time
}

// NewRetentionEnforcer creates a retention enforcer.
func NewRetentionEnforcer() *RetentionEnforcer {
	return &RetentionEnforcer{
		policies: make(map[string]RetentionPolicy),
	}
}

// SetPolicy sets the retention policy for a topic.
func (re *RetentionEnforcer) SetPolicy(topicName string, policy RetentionPolicy) {
	re.mu.Lock()
	defer re.mu.Unlock()
	re.policies[topicName] = policy
}

// GetPolicy returns the retention policy for a topic.
func (re *RetentionEnforcer) GetPolicy(topicName string) (RetentionPolicy, bool) {
	re.mu.RLock()
	defer re.mu.RUnlock()
	p, ok := re.policies[topicName]
	return p, ok
}

// RemovePolicy removes the retention policy for a topic.
func (re *RetentionEnforcer) RemovePolicy(topicName string) {
	re.mu.Lock()
	defer re.mu.Unlock()
	delete(re.policies, topicName)
}

// Enforce applies the retention policy to a topic.
func (re *RetentionEnforcer) Enforce(topic *Topic) int {
	re.mu.RLock()
	policy, ok := re.policies[topic.Name]
	re.mu.RUnlock()

	if !ok {
		return 0
	}

	removed := 0
	now := time.Now()

	topic.mu.RLock()
	partitions := topic.Partitions
	topic.mu.RUnlock()

	for _, p := range partitions {
		removed += re.enforcePartition(p, policy, now)
	}

	if removed > 0 {
		atomic.AddUint64(&re.stats.TotalEnforced, 1)
		atomic.AddUint64(&re.stats.MessagesRemoved, uint64(removed))
		re.stats.LastEnforcedAt = now
	}

	return removed
}

func (re *RetentionEnforcer) enforcePartition(p *Partition, policy RetentionPolicy, now time.Time) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	qLen := p.Queue.Len()
	if qLen == 0 {
		return 0
	}

	msgs := p.Queue.Drain(qLen)
	removed := 0
	var totalBytes int64

	for _, msg := range msgs {
		totalBytes += int64(msg.Size())
	}

	var kept int
	for i, msg := range msgs {
		shouldRemove := false

		// Check age
		if policy.MaxAge > 0 && now.Sub(msg.CreatedAt) > policy.MaxAge {
			shouldRemove = true
		}

		// Check message count (keep newest, remove oldest)
		if policy.MaxMessages > 0 && int64(len(msgs)-i) > policy.MaxMessages {
			shouldRemove = true
		}

		if shouldRemove {
			removed++
			continue
		}

		p.Queue.Enqueue(msg)
		kept++
	}

	_ = kept // keep for clarity
	return removed
}

// Stats returns retention enforcement statistics.
func (re *RetentionEnforcer) Stats() RetentionStats {
	return RetentionStats{
		TotalEnforced:   atomic.LoadUint64(&re.stats.TotalEnforced),
		MessagesRemoved: atomic.LoadUint64(&re.stats.MessagesRemoved),
		BytesReclaimed:  atomic.LoadUint64(&re.stats.BytesReclaimed),
		LastEnforcedAt:  re.stats.LastEnforcedAt,
	}
}

// PolicyCount returns the number of registered policies.
func (re *RetentionEnforcer) PolicyCount() int {
	re.mu.RLock()
	defer re.mu.RUnlock()
	return len(re.policies)
}