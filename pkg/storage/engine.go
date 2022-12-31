package storage

import (
	"sync"
	"time"
)

type Engine struct {
	mu        sync.RWMutex
	wal       *WAL
	segments  []*Segment
	index     *Index
	compactor *Compactor
	dir       string
	closed    bool
}

func NewEngine(dir string, segmentSize int64, compactMinAge time.Duration) (*Engine, error) {
	wal, err := NewWAL(dir+"/wal", segmentSize)
	if err != nil {
		return nil, err
	}

	idx, err := NewIndex(dir + "/main.idx")
	if err != nil {
		wal.Close()
		return nil, err
	}

	compactor := NewCompactor(dir+"/segments", segmentSize, compactMinAge)

	return &Engine{
		wal:       wal,
		index:     idx,
		compactor: compactor,
		dir:       dir,
	}, nil
}

func (e *Engine) Write(key, value []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return ErrWALClosed
	}

	rec := &WALRecord{
		Type:      RecordPut,
		Timestamp: time.Now().UnixNano(),
		Key:       key,
		Value:     value,
	}

	seq, err := e.wal.Append(rec)
	if err != nil {
		return err
	}

	e.index.Append(int64(seq), rec.Timestamp, uint32(len(key)+len(value)))
	return nil
}

func (e *Engine) Sync() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.wal.Sync()
}

func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.closed = true
	e.index.Save()
	return e.wal.Close()
}