package storage

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

var (
	ErrCorruptRecord = errors.New("corrupt WAL record: checksum mismatch")
	ErrWALClosed     = errors.New("WAL is closed")
	ErrRecordTooLarge = errors.New("record exceeds maximum size")
)

const (
	walHeaderSize   = 17 // 4 (crc) + 4 (len) + 8 (timestamp) + 1 (type)
	maxRecordSize   = 16 << 20 // 16 MB
	walFilePattern  = "wal-%06d.log"
)

type RecordType uint8

const (
	RecordPut    RecordType = 1
	RecordDelete RecordType = 2
	RecordCommit RecordType = 3
	RecordFence  RecordType = 4
)

type WALRecord struct {
	Type      RecordType
	Timestamp int64
	Key       []byte
	Value     []byte
}

type WAL struct {
	mu        sync.Mutex
	dir       string
	file      *os.File
	fileSize  int64
	fileSeq   int
	maxSize   int64
	closed    bool
	written   uint64
	synced    uint64
}

func NewWAL(dir string, maxFileSize int64) (*WAL, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	w := &WAL{
		dir:     dir,
		maxSize: maxFileSize,
	}

	if err := w.openNewFile(); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *WAL) Append(rec *WALRecord) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return 0, ErrWALClosed
	}

	data := encodeRecord(rec)
	if len(data) > maxRecordSize {
		return 0, ErrRecordTooLarge
	}

	if w.fileSize+int64(len(data)) > w.maxSize {
		if err := w.rotate(); err != nil {
			return 0, err
		}
	}

	n, err := w.file.Write(data)
	if err != nil {
		return 0, err
	}

	w.fileSize += int64(n)
	w.written++
	return w.written, nil
}

func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return ErrWALClosed
	}

	err := w.file.Sync()
	if err == nil {
		w.synced = w.written
	}
	return err
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}

	w.closed = true
	if w.file != nil {
		_ = w.file.Sync()
		return w.file.Close()
	}
	return nil
}

func (w *WAL) Written() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.written
}

func (w *WAL) rotate() error {
	if w.file != nil {
		_ = w.file.Sync()
		_ = w.file.Close()
	}
	w.fileSeq++
	return w.openNewFile()
}

func (w *WAL) openNewFile() error {
	name := filepath.Join(w.dir, walFileName(w.fileSeq))
	f, err := os.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	w.file = f
	w.fileSize = 0
	return nil
}

func walFileName(seq int) string {
	return filepath.Base(filepath.Clean(
		filepath.Join(".", formatSeq(seq)),
	))
}

func formatSeq(seq int) string {
	return "wal-" + zeroPad(seq, 6) + ".log"
}

func zeroPad(n, width int) string {
	s := strconv.Itoa(n)
	if len(s) >= width {
		return s
	}
	pad := make([]byte, width-len(s))
	for i := range pad {
		pad[i] = '0'
	}
	return string(pad) + s
}

func encodeRecord(rec *WALRecord) []byte {
	keyLen := len(rec.Key)
	valLen := len(rec.Value)
	totalPayload := 4 + keyLen + 4 + valLen
	buf := make([]byte, walHeaderSize+totalPayload)

	binary.BigEndian.PutUint32(buf[4:8], uint32(totalPayload))

	ts := rec.Timestamp
	if ts == 0 {
		ts = time.Now().UnixNano()
	}
	binary.BigEndian.PutUint64(buf[8:16], uint64(ts))
	buf[16] = byte(rec.Type)

	offset := walHeaderSize
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(keyLen))
	offset += 4
	copy(buf[offset:offset+keyLen], rec.Key)
	offset += keyLen
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(valLen))
	offset += 4
	copy(buf[offset:offset+valLen], rec.Value)

	crc := crc32.ChecksumIEEE(buf[4:])
	binary.BigEndian.PutUint32(buf[0:4], crc)

	return buf
}

func DecodeRecord(r io.Reader) (*WALRecord, error) {
	header := make([]byte, walHeaderSize)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}

	storedCRC := binary.BigEndian.Uint32(header[0:4])
	payloadLen := binary.BigEndian.Uint32(header[4:8])

	if payloadLen > maxRecordSize {
		return nil, ErrRecordTooLarge
	}

	payload := make([]byte, payloadLen)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}

	checkBuf := make([]byte, walHeaderSize-4+int(payloadLen))
	copy(checkBuf, header[4:])
	copy(checkBuf[walHeaderSize-4:], payload)
	computedCRC := crc32.ChecksumIEEE(checkBuf)

	if storedCRC != computedCRC {
		return nil, ErrCorruptRecord
	}

	rec := &WALRecord{
		Timestamp: int64(binary.BigEndian.Uint64(header[8:16])),
		Type:      RecordType(header[16]),
	}

	offset := 0
	keyLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	rec.Key = make([]byte, keyLen)
	copy(rec.Key, payload[offset:offset+keyLen])
	offset += keyLen
	valLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	rec.Value = make([]byte, valLen)
	copy(rec.Value, payload[offset:offset+valLen])

	return rec, nil
}