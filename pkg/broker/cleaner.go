package broker

import (
	"sync"
	"sync/atomic"
	"time"
)

// TopicCleaner periodically scans partitions and removes expired messages.
type TopicCleaner struct {
	mu       sync.Mutex
	broker   *Broker
	interval time.Duration
	stopCh   chan struct{}
	running  bool
	stats    CleanerStats
}

// CleanerStats tracks cleaning activity.
type CleanerStats struct {
	TotalScans    uint64
	TotalExpired  uint64
	LastScanAt    time.Time
	LastScanDur   time.Duration
}

// NewTopicCleaner creates a cleaner that checks for expired messages.
func NewTopicCleaner(b *Broker, interval time.Duration) *TopicCleaner {
	if interval <= 0 {
		interval = time.Minute
	}
	return &TopicCleaner{
		broker:   b,
		interval: interval,
		stopCh:   make(chan struct{}),
	}
}

// Start begins the background cleaning goroutine.
func (tc *TopicCleaner) Start() {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if tc.running {
		return
	}
	tc.running = true
	go tc.loop()
}

// Stop halts the background cleaner.
func (tc *TopicCleaner) Stop() {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	if !tc.running {
		return
	}
	tc.running = false
	close(tc.stopCh)
}

// Stats returns current cleaner statistics.
func (tc *TopicCleaner) Stats() CleanerStats {
	return CleanerStats{
		TotalScans:   atomic.LoadUint64(&tc.stats.TotalScans),
		TotalExpired: atomic.LoadUint64(&tc.stats.TotalExpired),
		LastScanAt:   tc.stats.LastScanAt,
		LastScanDur:  tc.stats.LastScanDur,
	}
}

func (tc *TopicCleaner) loop() {
	ticker := time.NewTicker(tc.interval)
	defer ticker.Stop()

	for {
		select {
		case <-tc.stopCh:
			return
		case <-ticker.C:
			tc.scan()
		}
	}
}

func (tc *TopicCleaner) scan() {
	start := time.Now()
	expired := tc.cleanAllTopics()

	atomic.AddUint64(&tc.stats.TotalScans, 1)
	atomic.AddUint64(&tc.stats.TotalExpired, uint64(expired))
	tc.stats.LastScanAt = start
	tc.stats.LastScanDur = time.Since(start)
}

func (tc *TopicCleaner) cleanAllTopics() int {
	tc.broker.mu.RLock()
	topics := make([]*Topic, 0, len(tc.broker.topics))
	for _, t := range tc.broker.topics {
		topics = append(topics, t)
	}
	tc.broker.mu.RUnlock()

	total := 0
	now := time.Now()

	for _, topic := range topics {
		total += tc.cleanTopic(topic, now)
	}
	return total
}

func (tc *TopicCleaner) cleanTopic(topic *Topic, now time.Time) int {
	topic.mu.RLock()
	partitions := topic.Partitions
	topic.mu.RUnlock()

	expired := 0
	for _, p := range partitions {
		expired += tc.cleanPartition(p, now)
	}
	return expired
}

func (tc *TopicCleaner) cleanPartition(p *Partition, now time.Time) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	expired := 0
	remaining := p.Queue.Len()
	if remaining == 0 {
		return 0
	}

	// Drain and re-enqueue non-expired messages
	msgs := p.Queue.Drain(remaining)
	for _, msg := range msgs {
		if now.After(msg.ExpiresAt) {
			expired++
			continue
		}
		p.Queue.Enqueue(msg)
	}
	return expired
}

// CleanOnce performs a single cleaning pass (useful for testing).
func (tc *TopicCleaner) CleanOnce() int {
	return tc.cleanAllTopics()
}