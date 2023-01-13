package broker

import (
	"sync"
	"sync/atomic"
	"time"
)

// BackpressureState represents the current backpressure level.
type BackpressureState uint8

const (
	BackpressureNone    BackpressureState = 0
	BackpressureLow     BackpressureState = 1
	BackpressureMedium  BackpressureState = 2
	BackpressureHigh    BackpressureState = 3
	BackpressureCritical BackpressureState = 4
)

// BackpressureMonitor tracks consumer consumption rates and detects slow consumers.
type BackpressureMonitor struct {
	mu            sync.RWMutex
	consumers     map[string]*ConsumerRate
	thresholds    BackpressureThresholds
	onSlowConsumer func(consumerID string, rate float64)
	checkInterval time.Duration
	stopCh        chan struct{}
	running       bool
}

// ConsumerRate tracks the consumption rate of a single consumer.
type ConsumerRate struct {
	ID            string
	MessageCount  uint64
	LastReset     time.Time
	WindowStart   time.Time
	WindowCount   uint64
	AverageRate   float64 // messages per second
	State         BackpressureState
}

// BackpressureThresholds defines the rate boundaries for each state.
type BackpressureThresholds struct {
	LowRate      float64 // below this = BackpressureLow
	MediumRate   float64 // below this = BackpressureMedium
	HighRate     float64 // below this = BackpressureHigh
	CriticalRate float64 // below this = BackpressureCritical
}

// DefaultThresholds returns sensible defaults.
func DefaultThresholds() BackpressureThresholds {
	return BackpressureThresholds{
		LowRate:      1000,
		MediumRate:   100,
		HighRate:     10,
		CriticalRate: 1,
	}
}

// NewBackpressureMonitor creates a new backpressure monitor.
func NewBackpressureMonitor(thresholds BackpressureThresholds, interval time.Duration) *BackpressureMonitor {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	return &BackpressureMonitor{
		consumers:     make(map[string]*ConsumerRate),
		thresholds:    thresholds,
		checkInterval: interval,
		stopCh:        make(chan struct{}),
	}
}

// SetSlowConsumerCallback sets a function called when a slow consumer is detected.
func (bm *BackpressureMonitor) SetSlowConsumerCallback(fn func(string, float64)) {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	bm.onSlowConsumer = fn
}

// RecordConsumption records a message consumption event for a consumer.
func (bm *BackpressureMonitor) RecordConsumption(consumerID string) {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	cr, ok := bm.consumers[consumerID]
	if !ok {
		now := time.Now()
		cr = &ConsumerRate{
			ID:          consumerID,
			LastReset:   now,
			WindowStart: now,
		}
		bm.consumers[consumerID] = cr
	}

	atomic.AddUint64(&cr.MessageCount, 1)
	atomic.AddUint64(&cr.WindowCount, 1)
}

// RemoveConsumer removes a consumer from monitoring.
func (bm *BackpressureMonitor) RemoveConsumer(consumerID string) {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	delete(bm.consumers, consumerID)
}

// GetState returns the backpressure state for a consumer.
func (bm *BackpressureMonitor) GetState(consumerID string) BackpressureState {
	bm.mu.RLock()
	defer bm.mu.RUnlock()

	cr, ok := bm.consumers[consumerID]
	if !ok {
		return BackpressureNone
	}
	return cr.State
}

// GetRate returns the current consumption rate for a consumer.
func (bm *BackpressureMonitor) GetRate(consumerID string) float64 {
	bm.mu.RLock()
	defer bm.mu.RUnlock()

	cr, ok := bm.consumers[consumerID]
	if !ok {
		return 0
	}
	return cr.AverageRate
}

// Evaluate recalculates rates and states for all consumers.
func (bm *BackpressureMonitor) Evaluate() {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	now := time.Now()

	for _, cr := range bm.consumers {
		elapsed := now.Sub(cr.WindowStart).Seconds()
		if elapsed < 0.001 {
			continue
		}

		count := atomic.LoadUint64(&cr.WindowCount)
		cr.AverageRate = float64(count) / elapsed

		cr.State = bm.classifyRate(cr.AverageRate)

		if cr.State >= BackpressureHigh && bm.onSlowConsumer != nil {
			bm.onSlowConsumer(cr.ID, cr.AverageRate)
		}

		// Reset window
		atomic.StoreUint64(&cr.WindowCount, 0)
		cr.WindowStart = now
	}
}

func (bm *BackpressureMonitor) classifyRate(rate float64) BackpressureState {
	if rate < bm.thresholds.CriticalRate {
		return BackpressureCritical
	}
	if rate < bm.thresholds.HighRate {
		return BackpressureHigh
	}
	if rate < bm.thresholds.MediumRate {
		return BackpressureMedium
	}
	if rate < bm.thresholds.LowRate {
		return BackpressureLow
	}
	return BackpressureNone
}

// ConsumerCount returns the number of monitored consumers.
func (bm *BackpressureMonitor) ConsumerCount() int {
	bm.mu.RLock()
	defer bm.mu.RUnlock()
	return len(bm.consumers)
}

// Start begins periodic evaluation.
func (bm *BackpressureMonitor) Start() {
	bm.mu.Lock()
	if bm.running {
		bm.mu.Unlock()
		return
	}
	bm.running = true
	bm.mu.Unlock()

	go func() {
		ticker := time.NewTicker(bm.checkInterval)
		defer ticker.Stop()
		for {
			select {
			case <-bm.stopCh:
				return
			case <-ticker.C:
				bm.Evaluate()
			}
		}
	}()
}

// Stop halts periodic evaluation.
func (bm *BackpressureMonitor) Stop() {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	if bm.running {
		bm.running = false
		close(bm.stopCh)
	}
}