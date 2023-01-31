package storage

import (
	"bufio"
	"encoding/binary"
	"os"
	"sort"
	"sync"
	"time"
)

const (
	indexEntrySize = 20 // 8 (offset) + 8 (timestamp) + 4 (size)
	indexMagic     = 0x49445831 // "IDX1"
)

type IndexEntry struct {
	Offset    int64
	Timestamp int64
	Size      uint32
}

type Index struct {
	mu              sync.RWMutex
	path            string
	entries         []IndexEntry
	lookup          map[int64]int
	lastCheckpoint  time.Time
	checkpointSeq   uint64
}

func NewIndex(path string) (*Index, error) {
	idx := &Index{
		path:   path,
		lookup: make(map[int64]int),
	}

	if _, err := os.Stat(path); err == nil {
		if err := idx.load(); err != nil {
			return nil, err
		}
	}

	return idx, nil
}

func (idx *Index) Append(offset int64, timestamp int64, size uint32) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	entry := IndexEntry{
		Offset:    offset,
		Timestamp: timestamp,
		Size:      size,
	}

	idx.lookup[offset] = len(idx.entries)
	idx.entries = append(idx.entries, entry)
}

func (idx *Index) Lookup(offset int64) (IndexEntry, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	pos, ok := idx.lookup[offset]
	if !ok {
		return IndexEntry{}, false
	}
	return idx.entries[pos], true
}

func (idx *Index) FindByTimestamp(ts int64) []IndexEntry {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	lo, hi := 0, len(idx.entries)-1
	pos := len(idx.entries)

	for lo <= hi {
		mid := (lo + hi) / 2
		if idx.entries[mid].Timestamp >= ts {
			pos = mid
			hi = mid - 1
		} else {
			lo = mid + 1
		}
	}

	if pos >= len(idx.entries) {
		return nil
	}

	result := make([]IndexEntry, len(idx.entries)-pos)
	copy(result, idx.entries[pos:])
	return result
}

func (idx *Index) Range(startOffset, endOffset int64) []IndexEntry {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	lo := sort.Search(len(idx.entries), func(i int) bool {
		return idx.entries[i].Offset >= startOffset
	})
	hi := sort.Search(len(idx.entries), func(i int) bool {
		return idx.entries[i].Offset > endOffset
	})

	if lo >= hi {
		return nil
	}

	result := make([]IndexEntry, hi-lo)
	copy(result, idx.entries[lo:hi])
	return result
}

func (idx *Index) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return len(idx.entries)
}

func (idx *Index) LastOffset() int64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if len(idx.entries) == 0 {
		return -1
	}
	return idx.entries[len(idx.entries)-1].Offset
}

func (idx *Index) TruncateAfter(offset int64) int {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	cutIdx := sort.Search(len(idx.entries), func(i int) bool {
		return idx.entries[i].Offset > offset
	})

	if cutIdx >= len(idx.entries) {
		return 0
	}

	removed := len(idx.entries) - cutIdx
	for _, e := range idx.entries[cutIdx:] {
		delete(idx.lookup, e.Offset)
	}
	idx.entries = idx.entries[:cutIdx]
	return removed
}

func (idx *Index) Save() error {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	f, err := os.Create(idx.path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := bufio.NewWriterSize(f, 64*1024)

	header := make([]byte, 8)
	binary.BigEndian.PutUint32(header[0:4], indexMagic)
	binary.BigEndian.PutUint32(header[4:8], uint32(len(idx.entries)))
	if _, err := w.Write(header); err != nil {
		return err
	}

	buf := make([]byte, indexEntrySize)
	for _, e := range idx.entries {
		binary.BigEndian.PutUint64(buf[0:8], uint64(e.Offset))
		binary.BigEndian.PutUint64(buf[8:16], uint64(e.Timestamp))
		binary.BigEndian.PutUint32(buf[16:20], e.Size)
		if _, err := w.Write(buf); err != nil {
			return err
		}
	}

	if err := w.Flush(); err != nil {
		return err
	}
	return f.Sync()
}

// Checkpoint saves the index to disk and records checkpoint metadata.
func (idx *Index) Checkpoint() error {
	if err := idx.Save(); err != nil {
		return err
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.lastCheckpoint = time.Now()
	idx.checkpointSeq++
	return nil
}

// LastCheckpointTime returns when the last checkpoint was taken.
func (idx *Index) LastCheckpointTime() time.Time {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.lastCheckpoint
}

// CheckpointSeq returns the checkpoint sequence number.
func (idx *Index) CheckpointSeq() uint64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.checkpointSeq
}

func (idx *Index) load() error {
	f, err := os.Open(idx.path)
	if err != nil {
		return err
	}
	defer f.Close()

	header := make([]byte, 8)
	if _, err := f.Read(header); err != nil {
		return err
	}

	magic := binary.BigEndian.Uint32(header[0:4])
	if magic != indexMagic {
		return ErrCorruptRecord
	}

	count := binary.BigEndian.Uint32(header[4:8])
	idx.entries = make([]IndexEntry, 0, count)

	buf := make([]byte, indexEntrySize)
	for i := uint32(0); i < count; i++ {
		if _, err := f.Read(buf); err != nil {
			return err
		}

		entry := IndexEntry{
			Offset:    int64(binary.BigEndian.Uint64(buf[0:8])),
			Timestamp: int64(binary.BigEndian.Uint64(buf[8:16])),
			Size:      binary.BigEndian.Uint32(buf[16:20]),
		}
		idx.lookup[entry.Offset] = len(idx.entries)
		idx.entries = append(idx.entries, entry)
	}

	return nil
}