package storage

import (
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// SegmentGC reclaims space from tombstoned entries in segments.
type SegmentGC struct {
	mu       sync.Mutex
	dir      string
	maxSegSz int64
	stats    GCStats
	running  bool
}

// GCStats tracks garbage collection metrics.
type GCStats struct {
	TotalRuns       uint64
	TotalReclaimed  uint64
	TotalTombstones uint64
	LastRunAt       time.Time
	LastDuration    time.Duration
}

// NewSegmentGC creates a garbage collector for segments.
func NewSegmentGC(dir string, maxSegSize int64) *SegmentGC {
	return &SegmentGC{
		dir:      dir,
		maxSegSz: maxSegSize,
	}
}

// Collect performs garbage collection on a segment.
func (gc *SegmentGC) Collect(seg *Segment) (*GCResult, error) {
	gc.mu.Lock()
	if gc.running {
		gc.mu.Unlock()
		return nil, nil
	}
	gc.running = true
	gc.mu.Unlock()

	defer func() {
		gc.mu.Lock()
		gc.running = false
		gc.mu.Unlock()
	}()

	start := time.Now()
	result := &GCResult{}

	seg.mu.RLock()
	path := seg.path
	keys := make([]string, 0, len(seg.offsets))
	for k := range seg.offsets {
		keys = append(keys, k)
	}
	totalEntries := seg.entries
	liveKeys := len(keys)
	seg.mu.RUnlock()

	result.TotalEntries = totalEntries
	result.LiveEntries = liveKeys
	result.TombstonedEntries = totalEntries - liveKeys

	if result.TombstonedEntries == 0 {
		return result, nil
	}

	// Build new segment with only live data
	tmpPath := path + ".gc.tmp"
	newSeg, err := NewSegment(tmpPath, gc.maxSegSz)
	if err != nil {
		return nil, err
	}

	for _, key := range keys {
		val, err := seg.Get([]byte(key))
		if err != nil {
			continue
		}
		if err := newSeg.Put([]byte(key), val); err != nil {
			newSeg.Close()
			os.Remove(tmpPath)
			return nil, err
		}
		result.CopiedEntries++
	}

	result.ReclaimedBytes = seg.Size() - newSeg.Size()
	newSeg.Close()

	atomic.AddUint64(&gc.stats.TotalRuns, 1)
	atomic.AddUint64(&gc.stats.TotalReclaimed, uint64(result.ReclaimedBytes))
	atomic.AddUint64(&gc.stats.TotalTombstones, uint64(result.TombstonedEntries))
	gc.stats.LastRunAt = time.Now()
	gc.stats.LastDuration = time.Since(start)

	result.Duration = gc.stats.LastDuration
	return result, nil
}

// GCResult describes the outcome of a GC run.
type GCResult struct {
	TotalEntries      int
	LiveEntries       int
	TombstonedEntries int
	CopiedEntries     int
	ReclaimedBytes    int64
	Duration          time.Duration
}

// Stats returns GC statistics.
func (gc *SegmentGC) Stats() GCStats {
	return GCStats{
		TotalRuns:       atomic.LoadUint64(&gc.stats.TotalRuns),
		TotalReclaimed:  atomic.LoadUint64(&gc.stats.TotalReclaimed),
		TotalTombstones: atomic.LoadUint64(&gc.stats.TotalTombstones),
		LastRunAt:       gc.stats.LastRunAt,
		LastDuration:    gc.stats.LastDuration,
	}
}

// IsRunning returns whether a GC is in progress.
func (gc *SegmentGC) IsRunning() bool {
	gc.mu.Lock()
	defer gc.mu.Unlock()
	return gc.running
}