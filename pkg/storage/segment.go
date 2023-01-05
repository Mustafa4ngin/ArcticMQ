package storage

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

var (
	ErrSegmentFull   = errors.New("segment is full")
	ErrSegmentClosed = errors.New("segment is closed")
	ErrNotFound      = errors.New("key not found in segment")
)

const (
	segmentMagic    = 0x41524354 // "ARCT"
	segmentVersion  = 1
	segHeaderSize   = 12 // 4 (magic) + 4 (version) + 4 (entry count)
	entryHeaderSize = 12 // 4 (keyLen) + 4 (valLen) + 4 (flags)
)

type SegmentEntry struct {
	Key   []byte
	Value []byte
	Flags uint32
}

type Segment struct {
	mu       sync.RWMutex
	path     string
	file     *os.File
	size     int64
	maxSize  int64
	entries  int
	closed   bool
	offsets  map[string]int64
}

func NewSegment(path string, maxSize int64) (*Segment, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	seg := &Segment{
		path:    path,
		file:    f,
		maxSize: maxSize,
		offsets: make(map[string]int64),
	}

	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}

	if info.Size() == 0 {
		if err := seg.writeHeader(); err != nil {
			f.Close()
			return nil, err
		}
	} else {
		if err := seg.loadExisting(); err != nil {
			f.Close()
			return nil, err
		}
	}

	return seg, nil
}

func (s *Segment) Put(key, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrSegmentClosed
	}

	entrySize := int64(entryHeaderSize + len(key) + len(value))
	if s.size+entrySize > s.maxSize {
		return ErrSegmentFull
	}

	buf := make([]byte, entrySize)
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(key)))
	binary.BigEndian.PutUint32(buf[4:8], uint32(len(value)))
	binary.BigEndian.PutUint32(buf[8:12], 0)
	copy(buf[entryHeaderSize:], key)
	copy(buf[entryHeaderSize+len(key):], value)

	if _, err := s.file.WriteAt(buf, s.size); err != nil {
		return err
	}

	s.offsets[string(key)] = s.size
	s.size += entrySize
	s.entries++

	return nil
}

func (s *Segment) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return nil, ErrSegmentClosed
	}

	offset, ok := s.offsets[string(key)]
	if !ok {
		return nil, ErrNotFound
	}

	header := make([]byte, entryHeaderSize)
	if _, err := s.file.ReadAt(header, offset); err != nil {
		return nil, err
	}

	keyLen := int(binary.BigEndian.Uint32(header[0:4]))
	valLen := int(binary.BigEndian.Uint32(header[4:8]))

	value := make([]byte, valLen)
	valOffset := offset + entryHeaderSize + int64(keyLen)
	if _, err := s.file.ReadAt(value, valOffset); err != nil {
		return nil, err
	}

	return value, nil
}

func (s *Segment) Has(key []byte) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.offsets[string(key)]
	return ok
}

func (s *Segment) Delete(key []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	offset, ok := s.offsets[string(key)]
	if !ok {
		return false
	}

	flagBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(flagBuf, 1) // tombstone flag
	s.file.WriteAt(flagBuf, offset+8)

	delete(s.offsets, string(key))
	return true
}

func (s *Segment) Entries() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.entries
}

func (s *Segment) Size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size
}

func (s *Segment) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.offsets))
	for k := range s.offsets {
		keys = append(keys, k)
	}
	return keys
}

func (s *Segment) Scan(fn func(key, value []byte) bool) error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return ErrSegmentClosed
	}

	header := make([]byte, entryHeaderSize)
	var valueBuf []byte

	for key, offset := range s.offsets {
		if _, err := s.file.ReadAt(header, offset); err != nil {
			return err
		}

		keyLen := int(binary.BigEndian.Uint32(header[0:4]))
		valLen := int(binary.BigEndian.Uint32(header[4:8]))
		flags := binary.BigEndian.Uint32(header[8:12])

		if flags&1 != 0 {
			continue
		}

		if cap(valueBuf) < valLen {
			valueBuf = make([]byte, valLen)
		} else {
			valueBuf = valueBuf[:valLen]
		}
		valOffset := offset + entryHeaderSize + int64(keyLen)
		if _, err := s.file.ReadAt(valueBuf, valOffset); err != nil {
			return err
		}

		if !fn([]byte(key), valueBuf) {
			break
		}
	}
	return nil
}

func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	s.updateEntryCount()
	return s.file.Close()
}

func (s *Segment) writeHeader() error {
	header := make([]byte, segHeaderSize)
	binary.BigEndian.PutUint32(header[0:4], segmentMagic)
	binary.BigEndian.PutUint32(header[4:8], segmentVersion)
	binary.BigEndian.PutUint32(header[8:12], 0)

	_, err := s.file.WriteAt(header, 0)
	if err != nil {
		return err
	}
	s.size = segHeaderSize
	return nil
}

func (s *Segment) loadExisting() error {
	header := make([]byte, segHeaderSize)
	if _, err := s.file.ReadAt(header, 0); err != nil {
		return err
	}

	magic := binary.BigEndian.Uint32(header[0:4])
	if magic != segmentMagic {
		return errors.New("invalid segment magic")
	}

	entryHdr := make([]byte, entryHeaderSize)
	var keyBuf []byte
	offset := int64(segHeaderSize)

	for {
		_, err := s.file.ReadAt(entryHdr, offset)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}

		keyLen := int(binary.BigEndian.Uint32(entryHdr[0:4]))
		valLen := int(binary.BigEndian.Uint32(entryHdr[4:8]))
		flags := binary.BigEndian.Uint32(entryHdr[8:12])

		if keyLen == 0 && valLen == 0 {
			break
		}

		if cap(keyBuf) < keyLen {
			keyBuf = make([]byte, keyLen)
		} else {
			keyBuf = keyBuf[:keyLen]
		}
		if _, err := s.file.ReadAt(keyBuf, offset+entryHeaderSize); err != nil {
			return err
		}

		if flags&1 == 0 {
			s.offsets[string(keyBuf)] = offset
		}

		entrySize := int64(entryHeaderSize + keyLen + valLen)
		offset += entrySize
		s.entries++
	}

	s.size = offset
	return nil
}

func (s *Segment) updateEntryCount() {
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, uint32(s.entries))
	s.file.WriteAt(buf, 8)
}

func SegmentPath(dir string, seq int) string {
	return filepath.Join(dir, "seg-"+zeroPad(seq, 6)+".dat")
}