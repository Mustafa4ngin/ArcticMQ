package broker

import (
	"sync"
	"time"
)

// Deduplicator provides message deduplication using a sliding window of recent IDs.
type Deduplicator struct {
	mu       sync.Mutex
	window   []dedupEntry
	lookup   map[string]struct{}
	maxSize  int
	ttl      time.Duration
	writePos int
	full     bool
	stats    DedupStats
}

type dedupEntry struct {
	id        string
	expiresAt time.Time
}

// DedupStats tracks deduplication metrics.
type DedupStats struct {
	TotalChecked    uint64
	TotalDuplicates uint64
	WindowSize      int
}

// NewDeduplicator creates a deduplicator with a sliding window.
func NewDeduplicator(windowSize int, ttl time.Duration) *Deduplicator {
	if windowSize <= 0 {
		windowSize = 10000
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &Deduplicator{
		window:  make([]dedupEntry, windowSize),
		lookup:  make(map[string]struct{}, windowSize),
		maxSize: windowSize,
		ttl:     ttl,
	}
}

// IsDuplicate checks if a message ID has been seen recently.
// Returns true if duplicate, false if new.
func (d *Deduplicator) IsDuplicate(messageID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.stats.TotalChecked++

	// Check if already in window
	if _, exists := d.lookup[messageID]; exists {
		d.stats.TotalDuplicates++
		return true
	}

	// Evict old entry at current position
	old := d.window[d.writePos]
	if old.id != "" {
		delete(d.lookup, old.id)
	}

	// Add new entry
	d.window[d.writePos] = dedupEntry{
		id:        messageID,
		expiresAt: time.Now().Add(d.ttl),
	}
	d.lookup[messageID] = struct{}{}

	d.writePos++
	if d.writePos >= d.maxSize {
		d.writePos = 0
		d.full = true
	}

	return false
}

// Purge removes expired entries from the window.
func (d *Deduplicator) Purge() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := time.Now()
	purged := 0

	limit := d.maxSize
	if !d.full {
		limit = d.writePos
	}

	for i := 0; i < limit; i++ {
		entry := &d.window[i]
		if entry.id != "" && now.After(entry.expiresAt) {
			delete(d.lookup, entry.id)
			entry.id = ""
			purged++
		}
	}
	return purged
}

// Reset clears the deduplication window.
func (d *Deduplicator) Reset() {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.lookup = make(map[string]struct{}, d.maxSize)
	d.window = make([]dedupEntry, d.maxSize)
	d.writePos = 0
	d.full = false
}

// Size returns the number of tracked IDs.
func (d *Deduplicator) Size() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.lookup)
}

// Stats returns deduplication statistics.
func (d *Deduplicator) Stats() DedupStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	return DedupStats{
		TotalChecked:    d.stats.TotalChecked,
		TotalDuplicates: d.stats.TotalDuplicates,
		WindowSize:      len(d.lookup),
	}
}