package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWALAppendAndDecode(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	rec := &WALRecord{
		Type:  RecordPut,
		Key:   []byte("hello"),
		Value: []byte("world"),
	}

	seq, err := w.Append(rec)
	if err != nil {
		t.Fatal(err)
	}
	if seq != 1 {
		t.Fatalf("expected seq 1, got %d", seq)
	}

	w.Close()

	f, err := os.Open(filepath.Join(dir, "wal-000000.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	decoded, err := DecodeRecord(f)
	if err != nil {
		t.Fatal(err)
	}

	if decoded.Type != RecordPut {
		t.Fatalf("expected RecordPut, got %d", decoded.Type)
	}
	if string(decoded.Key) != "hello" {
		t.Fatalf("expected key 'hello', got '%s'", decoded.Key)
	}
	if string(decoded.Value) != "world" {
		t.Fatalf("expected value 'world', got '%s'", decoded.Value)
	}
}

func TestWALMultipleRecords(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 100; i++ {
		rec := &WALRecord{
			Type:  RecordPut,
			Key:   []byte("key"),
			Value: []byte{byte(i)},
		}
		if _, err := w.Append(rec); err != nil {
			t.Fatalf("append %d failed: %v", i, err)
		}
	}

	if w.Written() != 100 {
		t.Fatalf("expected 100 written, got %d", w.Written())
	}
	w.Close()

	f, _ := os.Open(filepath.Join(dir, "wal-000000.log"))
	defer f.Close()
	count := 0
	for {
		_, err := DecodeRecord(f)
		if err != nil {
			break
		}
		count++
	}
	if count != 100 {
		t.Fatalf("expected 100 records decoded, got %d", count)
	}
}

func TestWALRotation(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 500)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 50; i++ {
		rec := &WALRecord{
			Type:  RecordPut,
			Key:   []byte("some-key"),
			Value: make([]byte, 20),
		}
		w.Append(rec)
	}
	w.Close()

	entries, _ := os.ReadDir(dir)
	if len(entries) < 2 {
		t.Fatalf("expected rotation to create multiple files, got %d", len(entries))
	}
}

func TestWALSync(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	w.Append(&WALRecord{Type: RecordPut, Key: []byte("k"), Value: []byte("v")})
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestWALClosedError(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	w.Close()

	_, err = w.Append(&WALRecord{Type: RecordPut, Key: []byte("k"), Value: []byte("v")})
	if err != ErrWALClosed {
		t.Fatalf("expected ErrWALClosed, got %v", err)
	}
}

func TestWALCorruptionDetection(t *testing.T) {
	rec := &WALRecord{
		Type:      RecordPut,
		Timestamp: time.Now().UnixNano(),
		Key:       []byte("key"),
		Value:     []byte("value"),
	}

	data := encodeRecord(rec)
	data[10] ^= 0xFF // corrupt a byte

	_, err := DecodeRecord(bytes.NewReader(data))
	if err != ErrCorruptRecord {
		t.Fatalf("expected ErrCorruptRecord, got %v", err)
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	types := []RecordType{RecordPut, RecordDelete, RecordCommit, RecordFence}

	for _, rt := range types {
		rec := &WALRecord{
			Type:      rt,
			Timestamp: time.Now().UnixNano(),
			Key:       []byte("round-trip-key"),
			Value:     []byte("round-trip-value"),
		}

		data := encodeRecord(rec)
		decoded, err := DecodeRecord(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("decode failed for type %d: %v", rt, err)
		}

		if decoded.Type != rt {
			t.Fatalf("type mismatch: expected %d, got %d", rt, decoded.Type)
		}
		if string(decoded.Key) != string(rec.Key) {
			t.Fatalf("key mismatch")
		}
		if string(decoded.Value) != string(rec.Value) {
			t.Fatalf("value mismatch")
		}
	}
}

func TestWALEmptyKeyValue(t *testing.T) {
	rec := &WALRecord{
		Type:  RecordPut,
		Key:   []byte{},
		Value: []byte{},
	}

	data := encodeRecord(rec)
	decoded, err := DecodeRecord(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.Key) != 0 || len(decoded.Value) != 0 {
		t.Fatal("expected empty key and value")
	}
}

// --- Commit 39: WAL append, rotate, sync, and record encode/decode tests ---

func TestWALWrittenCounter(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	if w.Written() != 0 {
		t.Fatal("initial written should be 0")
	}

	for i := 0; i < 10; i++ {
		w.Append(&WALRecord{Type: RecordPut, Key: []byte("k"), Value: []byte("v")})
	}

	if w.Written() != 10 {
		t.Fatalf("expected 10 written, got %d", w.Written())
	}
}

func TestWALSyncAfterClose(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	w.Close()

	if err := w.Sync(); err != ErrWALClosed {
		t.Fatalf("expected ErrWALClosed on sync after close, got %v", err)
	}
}

func TestWALCloseIdempotent(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	w.Close()
	if err := w.Close(); err != nil {
		t.Fatalf("second close should not error: %v", err)
	}
}

func TestWALRotationSequence(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 200)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 100; i++ {
		w.Append(&WALRecord{Type: RecordPut, Key: []byte("key"), Value: make([]byte, 10)})
	}
	w.Close()

	entries, _ := os.ReadDir(dir)
	walFiles := 0
	for _, e := range entries {
		if !e.IsDir() {
			walFiles++
		}
	}
	if walFiles < 3 {
		t.Fatalf("expected at least 3 WAL files, got %d", walFiles)
	}
}

func TestRecordEncodeDecodeTimestamp(t *testing.T) {
	ts := time.Now().UnixNano()
	rec := &WALRecord{
		Type:      RecordCommit,
		Timestamp: ts,
		Key:       []byte("ts-key"),
		Value:     []byte("ts-val"),
	}

	data := encodeRecord(rec)
	decoded, err := DecodeRecord(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Timestamp != ts {
		t.Fatalf("timestamp mismatch: expected %d, got %d", ts, decoded.Timestamp)
	}
}

func TestWALLargeRecord(t *testing.T) {
	rec := &WALRecord{
		Type:  RecordPut,
		Key:   []byte("big"),
		Value: make([]byte, 100000),
	}
	for i := range rec.Value {
		rec.Value[i] = byte(i % 256)
	}

	data := encodeRecord(rec)
	decoded, err := DecodeRecord(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.Value, rec.Value) {
		t.Fatal("large value mismatch")
	}
}