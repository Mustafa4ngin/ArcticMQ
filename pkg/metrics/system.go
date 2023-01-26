package metrics

import (
	"runtime"
	"sync"
	"time"
)

// SystemStats reports runtime metrics: goroutines, memory, GC stats.
type SystemStats struct {
	mu        sync.Mutex
	startedAt time.Time
}

// SystemStatsSnapshot is a point-in-time system metrics snapshot.
type SystemStatsSnapshot struct {
	Timestamp     time.Time
	Uptime        time.Duration
	NumGoroutines int
	NumCPU        int

	// Memory
	HeapAlloc    uint64
	HeapSys      uint64
	HeapInuse    uint64
	HeapIdle     uint64
	HeapObjects  uint64
	StackInuse   uint64
	TotalAlloc   uint64
	Sys          uint64

	// GC
	NumGC        uint32
	PauseTotalNs uint64
	LastGCNs     uint64
	GCCPUPercent float64
}

// NewSystemStats creates a system stats reporter.
func NewSystemStats() *SystemStats {
	return &SystemStats{
		startedAt: time.Now(),
	}
}

// Snapshot captures the current system state.
func (ss *SystemStats) Snapshot() SystemStatsSnapshot {
	ss.mu.Lock()
	defer ss.mu.Unlock()

	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	return SystemStatsSnapshot{
		Timestamp:     time.Now(),
		Uptime:        time.Since(ss.startedAt),
		NumGoroutines: runtime.NumGoroutine(),
		NumCPU:        runtime.NumCPU(),
		HeapAlloc:     mem.HeapAlloc,
		HeapSys:       mem.HeapSys,
		HeapInuse:     mem.HeapInuse,
		HeapIdle:      mem.HeapIdle,
		HeapObjects:   mem.HeapObjects,
		StackInuse:    mem.StackInuse,
		TotalAlloc:    mem.TotalAlloc,
		Sys:           mem.Sys,
		NumGC:         mem.NumGC,
		PauseTotalNs:  mem.PauseTotalNs,
		LastGCNs:      mem.LastGC,
		GCCPUPercent:  mem.GCCPUFraction,
	}
}

// RegisterWith populates a metrics registry with system gauges.
func (ss *SystemStats) RegisterWith(r *Registry) {
	snap := ss.Snapshot()

	r.Gauge("runtime_goroutines", nil).Set(int64(snap.NumGoroutines))
	r.Gauge("runtime_heap_alloc_bytes", nil).Set(int64(snap.HeapAlloc))
	r.Gauge("runtime_heap_sys_bytes", nil).Set(int64(snap.HeapSys))
	r.Gauge("runtime_heap_objects", nil).Set(int64(snap.HeapObjects))
	r.Gauge("runtime_stack_inuse_bytes", nil).Set(int64(snap.StackInuse))
	r.Gauge("runtime_sys_bytes", nil).Set(int64(snap.Sys))
	r.Gauge("runtime_gc_count", nil).Set(int64(snap.NumGC))
}

// Uptime returns the duration since creation.
func (ss *SystemStats) Uptime() time.Duration {
	return time.Since(ss.startedAt)
}