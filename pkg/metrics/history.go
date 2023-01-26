package metrics

import (
	"sync"
	"time"
)

// StatsSnapshot is a timestamped registry snapshot.
type StatsSnapshot struct {
	Timestamp time.Time
	Data      RegistrySnapshot
}

// StatsHistory keeps a ring buffer of stats snapshots for monitoring.
type StatsHistory struct {
	mu       sync.RWMutex
	snapshots []StatsSnapshot
	maxSize   int
	writePos  int
	full      bool
}

// NewStatsHistory creates a history buffer.
func NewStatsHistory(maxSize int) *StatsHistory {
	if maxSize <= 0 {
		maxSize = 360
	}
	return &StatsHistory{
		snapshots: make([]StatsSnapshot, maxSize),
		maxSize:   maxSize,
	}
}

// Record adds a new snapshot to the history.
func (sh *StatsHistory) Record(snap RegistrySnapshot) {
	sh.mu.Lock()
	defer sh.mu.Unlock()

	sh.snapshots[sh.writePos] = StatsSnapshot{
		Timestamp: time.Now(),
		Data:      snap,
	}

	sh.writePos++
	if sh.writePos >= sh.maxSize {
		sh.writePos = 0
		sh.full = true
	}
}

// Latest returns the most recent snapshot.
func (sh *StatsHistory) Latest() (StatsSnapshot, bool) {
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	if !sh.full && sh.writePos == 0 {
		return StatsSnapshot{}, false
	}

	idx := sh.writePos - 1
	if idx < 0 {
		idx = sh.maxSize - 1
	}
	return sh.snapshots[idx], true
}

// GetAll returns all recorded snapshots in chronological order.
func (sh *StatsHistory) GetAll() []StatsSnapshot {
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	count := sh.Len()
	if count == 0 {
		return nil
	}

	result := make([]StatsSnapshot, 0, count)

	if sh.full {
		// Read from writePos to end, then from 0 to writePos
		for i := sh.writePos; i < sh.maxSize; i++ {
			result = append(result, sh.snapshots[i])
		}
		for i := 0; i < sh.writePos; i++ {
			result = append(result, sh.snapshots[i])
		}
	} else {
		result = append(result, sh.snapshots[:sh.writePos]...)
	}
	return result
}

// GetSince returns snapshots since a given time.
func (sh *StatsHistory) GetSince(since time.Time) []StatsSnapshot {
	all := sh.GetAll()
	var result []StatsSnapshot
	for _, s := range all {
		if s.Timestamp.After(since) || s.Timestamp.Equal(since) {
			result = append(result, s)
		}
	}
	return result
}

// Len returns the number of recorded snapshots.
func (sh *StatsHistory) Len() int {
	if sh.full {
		return sh.maxSize
	}
	return sh.writePos
}

// Clear removes all snapshots.
func (sh *StatsHistory) Clear() {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.writePos = 0
	sh.full = false
}