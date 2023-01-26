package tracing

import (
	"sync"
	"sync/atomic"
	"time"
)

// SlowOpDetector logs operations exceeding configurable thresholds.
type SlowOpDetector struct {
	mu         sync.RWMutex
	threshold  time.Duration
	onSlow     func(name string, duration time.Duration)
	stats      SlowOpStats
	slowOps    []SlowOpRecord
	maxRecords int
}

// SlowOpRecord describes a slow operation.
type SlowOpRecord struct {
	Name      string
	Duration  time.Duration
	Timestamp time.Time
}

// SlowOpStats tracks slow operation statistics.
type SlowOpStats struct {
	TotalChecked uint64
	TotalSlow    uint64
	MaxDuration  time.Duration
}

// NewSlowOpDetector creates a slow operation detector.
func NewSlowOpDetector(threshold time.Duration, maxRecords int) *SlowOpDetector {
	if threshold <= 0 {
		threshold = 100 * time.Millisecond
	}
	if maxRecords <= 0 {
		maxRecords = 1000
	}
	return &SlowOpDetector{
		threshold:  threshold,
		slowOps:    make([]SlowOpRecord, 0, 64),
		maxRecords: maxRecords,
	}
}

// SetCallback sets a function called for each slow operation.
func (d *SlowOpDetector) SetCallback(fn func(string, time.Duration)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.onSlow = fn
}

// Check records an operation and checks if it was slow.
func (d *SlowOpDetector) Check(name string, duration time.Duration) bool {
	atomic.AddUint64(&d.stats.TotalChecked, 1)

	if duration < d.threshold {
		return false
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	atomic.AddUint64(&d.stats.TotalSlow, 1)

	if duration > d.stats.MaxDuration {
		d.stats.MaxDuration = duration
	}

	record := SlowOpRecord{
		Name:      name,
		Duration:  duration,
		Timestamp: time.Now(),
	}

	if len(d.slowOps) < d.maxRecords {
		d.slowOps = append(d.slowOps, record)
	}

	if d.onSlow != nil {
		d.onSlow(name, duration)
	}

	return true
}

// TimeOp measures an operation and checks if it was slow.
func (d *SlowOpDetector) TimeOp(name string, fn func()) time.Duration {
	start := time.Now()
	fn()
	dur := time.Since(start)
	d.Check(name, dur)
	return dur
}

// SlowOps returns all recorded slow operations.
func (d *SlowOpDetector) SlowOps() []SlowOpRecord {
	d.mu.RLock()
	defer d.mu.RUnlock()

	result := make([]SlowOpRecord, len(d.slowOps))
	copy(result, d.slowOps)
	return result
}

// Stats returns slow operation statistics.
func (d *SlowOpDetector) Stats() SlowOpStats {
	return SlowOpStats{
		TotalChecked: atomic.LoadUint64(&d.stats.TotalChecked),
		TotalSlow:    atomic.LoadUint64(&d.stats.TotalSlow),
		MaxDuration:  d.stats.MaxDuration,
	}
}

// SetThreshold changes the slow operation threshold.
func (d *SlowOpDetector) SetThreshold(t time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.threshold = t
}

// Clear removes all recorded slow operations.
func (d *SlowOpDetector) Clear() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.slowOps = d.slowOps[:0]
}