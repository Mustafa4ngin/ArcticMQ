package storage

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type CompactStats struct {
	SegmentsBefore int
	SegmentsAfter  int
	KeysBefore     int
	KeysAfter      int
	BytesBefore    int64
	BytesAfter     int64
	Duration       time.Duration
}

type Compactor struct {
	mu        sync.Mutex
	dir       string
	maxSegSz  int64
	minAge    time.Duration
	running   bool
}

func NewCompactor(dir string, maxSegmentSize int64, minAge time.Duration) *Compactor {
	return &Compactor{
		dir:      dir,
		maxSegSz: maxSegmentSize,
		minAge:   minAge,
	}
}

func (c *Compactor) Compact() (*CompactStats, error) {
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return nil, nil
	}
	c.running = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.running = false
		c.mu.Unlock()
	}()

	start := time.Now()
	stats := &CompactStats{}

	segFiles, err := c.findSegmentFiles()
	if err != nil {
		return nil, err
	}

	if len(segFiles) < 2 {
		return stats, nil
	}

	stats.SegmentsBefore = len(segFiles)

	cutoff := time.Now().Add(-c.minAge)
	var toCompact []string
	for _, sf := range segFiles {
		info, err := os.Stat(sf)
		if err != nil {
			continue
		}
		if info.ModTime().Before(cutoff) {
			toCompact = append(toCompact, sf)
		}
	}

	if len(toCompact) < 2 {
		stats.SegmentsAfter = stats.SegmentsBefore
		return stats, nil
	}

	merged := make(map[string][]byte)
	for _, sf := range toCompact {
		seg, err := NewSegment(sf, c.maxSegSz)
		if err != nil {
			continue
		}

		for _, key := range seg.Keys() {
			val, err := seg.Get([]byte(key))
			if err == nil {
				stats.KeysBefore++
				merged[key] = val
			}
		}
		stats.BytesBefore += seg.Size()
		seg.Close()
	}

	stats.KeysAfter = len(merged)

	outPath := filepath.Join(c.dir, "compact-tmp.dat")
	outSeg, err := NewSegment(outPath, c.maxSegSz*int64(len(toCompact)))
	if err != nil {
		return nil, err
	}

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		if err := outSeg.Put([]byte(k), merged[k]); err != nil {
			outSeg.Close()
			os.Remove(outPath)
			return nil, err
		}
	}

	stats.BytesAfter = outSeg.Size()
	outSeg.Close()

	for _, sf := range toCompact {
		os.Remove(sf)
	}

	finalPath := toCompact[0]
	if err := os.Rename(outPath, finalPath); err != nil {
		return nil, err
	}

	stats.SegmentsAfter = stats.SegmentsBefore - len(toCompact) + 1
	stats.Duration = time.Since(start)

	return stats, nil
}

func (c *Compactor) IsRunning() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running
}

func (c *Compactor) findSegmentFiles() ([]string, error) {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return nil, err
	}

	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), "seg-") && strings.HasSuffix(e.Name(), ".dat") {
			files = append(files, filepath.Join(c.dir, e.Name()))
		}
	}
	sort.Strings(files)
	return files, nil
}