package storage

import (
	"sync"
	"sync/atomic"
	"time"
)

// WriteBatcher batches multiple writes for efficient WAL flushing.
type WriteBatcher struct {
	mu            sync.Mutex
	wal           *WAL
	buffer        []*WALRecord
	maxBatchSize  int
	flushInterval time.Duration
	stopCh        chan struct{}
	running       bool
	stats         BatchStats
	onFlush       func(count int)
}

// BatchStats tracks write batching metrics.
type BatchStats struct {
	TotalBatches uint64
	TotalRecords uint64
	TotalFlushes uint64
	LastFlushAt  time.Time
}

// NewWriteBatcher creates a write batcher for the WAL.
func NewWriteBatcher(wal *WAL, maxBatchSize int, flushInterval time.Duration) *WriteBatcher {
	if maxBatchSize <= 0 {
		maxBatchSize = 100
	}
	if flushInterval <= 0 {
		flushInterval = 100 * time.Millisecond
	}
	return &WriteBatcher{
		wal:           wal,
		buffer:        make([]*WALRecord, 0, maxBatchSize),
		maxBatchSize:  maxBatchSize,
		flushInterval: flushInterval,
		stopCh:        make(chan struct{}),
	}
}

// Append adds a record to the batch. Flushes if batch is full.
func (wb *WriteBatcher) Append(rec *WALRecord) error {
	wb.mu.Lock()
	wb.buffer = append(wb.buffer, rec)
	shouldFlush := len(wb.buffer) >= wb.maxBatchSize
	wb.mu.Unlock()

	if shouldFlush {
		return wb.Flush()
	}
	return nil
}

// Flush writes all buffered records to the WAL.
func (wb *WriteBatcher) Flush() error {
	wb.mu.Lock()
	if len(wb.buffer) == 0 {
		wb.mu.Unlock()
		return nil
	}

	batch := wb.buffer
	wb.buffer = make([]*WALRecord, 0, wb.maxBatchSize)
	wb.mu.Unlock()

	for _, rec := range batch {
		if _, err := wb.wal.Append(rec); err != nil {
			return err
		}
	}

	if err := wb.wal.Sync(); err != nil {
		return err
	}

	atomic.AddUint64(&wb.stats.TotalBatches, 1)
	atomic.AddUint64(&wb.stats.TotalRecords, uint64(len(batch)))
	atomic.AddUint64(&wb.stats.TotalFlushes, 1)
	wb.stats.LastFlushAt = time.Now()

	wb.mu.Lock()
	callback := wb.onFlush
	wb.mu.Unlock()

	if callback != nil {
		callback(len(batch))
	}

	return nil
}

// SetOnFlush sets a callback for each flush.
func (wb *WriteBatcher) SetOnFlush(fn func(int)) {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	wb.onFlush = fn
}

// Start begins the periodic flush loop.
func (wb *WriteBatcher) Start() {
	wb.mu.Lock()
	if wb.running {
		wb.mu.Unlock()
		return
	}
	wb.running = true
	wb.mu.Unlock()

	go wb.loop()
}

// Stop flushes remaining records and stops the loop.
func (wb *WriteBatcher) Stop() error {
	wb.mu.Lock()
	if !wb.running {
		wb.mu.Unlock()
		return nil
	}
	wb.running = false
	close(wb.stopCh)
	wb.mu.Unlock()

	return wb.Flush()
}

func (wb *WriteBatcher) loop() {
	ticker := time.NewTicker(wb.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-wb.stopCh:
			return
		case <-ticker.C:
			wb.Flush()
		}
	}
}

// BufferedCount returns the number of buffered records.
func (wb *WriteBatcher) BufferedCount() int {
	wb.mu.Lock()
	defer wb.mu.Unlock()
	return len(wb.buffer)
}

// Stats returns batch statistics.
func (wb *WriteBatcher) Stats() BatchStats {
	return BatchStats{
		TotalBatches: atomic.LoadUint64(&wb.stats.TotalBatches),
		TotalRecords: atomic.LoadUint64(&wb.stats.TotalRecords),
		TotalFlushes: atomic.LoadUint64(&wb.stats.TotalFlushes),
		LastFlushAt:  wb.stats.LastFlushAt,
	}
}