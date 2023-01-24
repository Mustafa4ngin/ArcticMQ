package dlq

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

// DLQScheduler periodically retries eligible dead letters.
type DLQScheduler struct {
	mu         sync.Mutex
	dlq        *DeadLetterQueue
	policy     *RetryPolicy
	interval   time.Duration
	maxPerRun  int
	stopCh     chan struct{}
	running    bool
	onRetry    func(msg *message.Message)
	stats      SchedulerStats
}

// SchedulerStats tracks DLQ scheduler activity.
type SchedulerStats struct {
	TotalRuns     uint64
	TotalRetried  uint64
	TotalExpired  uint64
	LastRunAt     time.Time
}

// NewDLQScheduler creates a DLQ retry scheduler.
func NewDLQScheduler(dlq *DeadLetterQueue, policy *RetryPolicy, interval time.Duration, maxPerRun int) *DLQScheduler {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	if maxPerRun <= 0 {
		maxPerRun = 100
	}
	return &DLQScheduler{
		dlq:       dlq,
		policy:    policy,
		interval:  interval,
		maxPerRun: maxPerRun,
		stopCh:    make(chan struct{}),
	}
}

// SetOnRetry sets a callback for each retried message.
func (ds *DLQScheduler) SetOnRetry(fn func(*message.Message)) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	ds.onRetry = fn
}

// Start begins the scheduler loop.
func (ds *DLQScheduler) Start() {
	ds.mu.Lock()
	if ds.running {
		ds.mu.Unlock()
		return
	}
	ds.running = true
	ds.mu.Unlock()

	go ds.loop()
}

// Stop halts the scheduler.
func (ds *DLQScheduler) Stop() {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	if ds.running {
		ds.running = false
		close(ds.stopCh)
	}
}

func (ds *DLQScheduler) loop() {
	ticker := time.NewTicker(ds.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ds.stopCh:
			return
		case <-ticker.C:
			ds.run()
		}
	}
}

// Run performs a single retry pass.
func (ds *DLQScheduler) run() {
	ds.mu.Lock()
	callback := ds.onRetry
	ds.mu.Unlock()

	atomic.AddUint64(&ds.stats.TotalRuns, 1)
	ds.stats.LastRunAt = time.Now()

	messages := ds.dlq.Peek(ds.maxPerRun)
	retried := 0

	for _, dm := range messages {
		if !ds.policy.ShouldRetry(dm.Original) {
			atomic.AddUint64(&ds.stats.TotalExpired, 1)
			continue
		}

		retryMsg, ok := ds.dlq.RetryOne(dm.Original.ID)
		if !ok {
			continue
		}

		retried++
		if callback != nil {
			callback(retryMsg)
		}
	}

	atomic.AddUint64(&ds.stats.TotalRetried, uint64(retried))
}

// RunOnce performs a single retry pass (for testing).
func (ds *DLQScheduler) RunOnce() int {
	messages := ds.dlq.Peek(ds.maxPerRun)
	retried := 0

	for _, dm := range messages {
		if !ds.policy.ShouldRetry(dm.Original) {
			continue
		}
		if _, ok := ds.dlq.RetryOne(dm.Original.ID); ok {
			retried++
		}
	}
	return retried
}

// Stats returns scheduler statistics.
func (ds *DLQScheduler) Stats() SchedulerStats {
	return SchedulerStats{
		TotalRuns:    atomic.LoadUint64(&ds.stats.TotalRuns),
		TotalRetried: atomic.LoadUint64(&ds.stats.TotalRetried),
		TotalExpired: atomic.LoadUint64(&ds.stats.TotalExpired),
		LastRunAt:    ds.stats.LastRunAt,
	}
}

// IsRunning returns whether the scheduler is active.
func (ds *DLQScheduler) IsRunning() bool {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	return ds.running
}