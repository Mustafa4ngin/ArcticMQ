package storage

import (
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// WALRecovery reads and replays WAL records for engine startup.
type WALRecovery struct {
	mu        sync.Mutex
	walDir    string
	stats     RecoveryStats
	onRecord  func(rec *WALRecord)
}

// RecoveryStats tracks WAL recovery metrics.
type RecoveryStats struct {
	FilesScanned   int
	RecordsReplayed int
	CorruptRecords int
	Duration       time.Duration
	LastRecoveryAt time.Time
}

// NewWALRecovery creates a new WAL recovery processor.
func NewWALRecovery(walDir string) *WALRecovery {
	return &WALRecovery{
		walDir: walDir,
	}
}

// SetOnRecord sets a callback for each replayed record.
func (r *WALRecovery) SetOnRecord(fn func(*WALRecord)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onRecord = fn
}

// Recover reads and replays all WAL files.
func (r *WALRecovery) Recover() (*RecoveryStats, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	start := time.Now()
	stats := &RecoveryStats{LastRecoveryAt: start}

	files, err := r.findWALFiles()
	if err != nil {
		return nil, err
	}

	stats.FilesScanned = len(files)

	for _, walFile := range files {
		records, corrupt, err := r.replayFile(walFile)
		if err != nil {
			continue
		}
		stats.RecordsReplayed += records
		stats.CorruptRecords += corrupt
	}

	stats.Duration = time.Since(start)
	r.stats = *stats
	return stats, nil
}

func (r *WALRecovery) replayFile(path string) (replayed, corrupt int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()

	for {
		rec, recErr := DecodeRecord(f)
		if recErr != nil {
			if recErr == io.EOF || recErr == io.ErrUnexpectedEOF {
				break
			}
			if recErr == ErrCorruptRecord {
				corrupt++
				continue
			}
			break
		}

		replayed++
		if r.onRecord != nil {
			r.onRecord(rec)
		}
	}

	return replayed, corrupt, nil
}

func (r *WALRecovery) findWALFiles() ([]string, error) {
	entries, err := os.ReadDir(r.walDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), "wal-") && strings.HasSuffix(e.Name(), ".log") {
			files = append(files, filepath.Join(r.walDir, e.Name()))
		}
	}
	sort.Strings(files)
	return files, nil
}

// Stats returns the last recovery statistics.
func (r *WALRecovery) Stats() RecoveryStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

// HasWALFiles checks if there are WAL files to recover.
func (r *WALRecovery) HasWALFiles() bool {
	files, err := r.findWALFiles()
	if err != nil {
		return false
	}
	return len(files) > 0
}