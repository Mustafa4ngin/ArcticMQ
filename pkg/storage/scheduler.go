package storage

import (
	"sync"
	"sync/atomic"
	"time"
)

// CompactionScheduler runs compaction at configurable intervals.
type CompactionScheduler struct {
	mu        sync.Mutex
	compactor *Compactor
	interval  time.Duration
	stopCh    chan struct{}
	running   bool
	stats     CompactionSchedulerStats
	onComplete func(*CompactStats)
}

// CompactionSchedulerStats tracks scheduler activity.
type CompactionSchedulerStats struct {
	TotalRuns       uint64
	TotalCompacted  uint64
	TotalSkipped    uint64
	LastRunAt       time.Time
}

// NewCompactionScheduler creates a scheduler for automatic compaction.
func NewCompactionScheduler(compactor *Compactor, interval time.Duration) *CompactionScheduler {
	if interval <= 0 {
		interval = 10 * time.Minute
	}
	return &CompactionScheduler{
		compactor: compactor,
		interval:  interval,
		stopCh:    make(chan struct{}),
	}
}

// SetOnComplete sets a callback for compaction completion.
func (cs *CompactionScheduler) SetOnComplete(fn func(*CompactStats)) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.onComplete = fn
}

// Start begins the scheduler loop.
func (cs *CompactionScheduler) Start() {
	cs.mu.Lock()
	if cs.running {
		cs.mu.Unlock()
		return
	}
	cs.running = true
	cs.mu.Unlock()

	go cs.loop()
}

// Stop halts the scheduler.
func (cs *CompactionScheduler) Stop() {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.running {
		cs.running = false
		close(cs.stopCh)
	}
}

func (cs *CompactionScheduler) loop() {
	ticker := time.NewTicker(cs.interval)
	defer ticker.Stop()

	for {
		select {
		case <-cs.stopCh:
			return
		case <-ticker.C:
			cs.runCompaction()
		}
	}
}

func (cs *CompactionScheduler) runCompaction() {
	atomic.AddUint64(&cs.stats.TotalRuns, 1)
	cs.stats.LastRunAt = time.Now()

	result, err := cs.compactor.Compact()
	if err != nil || result == nil {
		atomic.AddUint64(&cs.stats.TotalSkipped, 1)
		return
	}

	atomic.AddUint64(&cs.stats.TotalCompacted, 1)

	cs.mu.Lock()
	callback := cs.onComplete
	cs.mu.Unlock()

	if callback != nil {
		callback(result)
	}
}

// RunOnce performs a single compaction pass.
func (cs *CompactionScheduler) RunOnce() (*CompactStats, error) {
	return cs.compactor.Compact()
}

// Stats returns scheduler statistics.
func (cs *CompactionScheduler) Stats() CompactionSchedulerStats {
	return CompactionSchedulerStats{
		TotalRuns:      atomic.LoadUint64(&cs.stats.TotalRuns),
		TotalCompacted: atomic.LoadUint64(&cs.stats.TotalCompacted),
		TotalSkipped:   atomic.LoadUint64(&cs.stats.TotalSkipped),
		LastRunAt:      cs.stats.LastRunAt,
	}
}

// IsRunning returns whether the scheduler is active.
func (cs *CompactionScheduler) IsRunning() bool {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.running
}