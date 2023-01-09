package storage

import (
	"path/filepath"
	"testing"
)

func TestSegmentPutGet(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	if err := seg.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatal(err)
	}

	val, err := seg.Get([]byte("key1"))
	if err != nil {
		t.Fatal(err)
	}
	if string(val) != "value1" {
		t.Fatalf("expected 'value1', got '%s'", val)
	}
}

func TestSegmentMultipleEntries(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	for i := 0; i < 50; i++ {
		key := []byte("key-" + zeroPad(i, 4))
		val := []byte("value-" + zeroPad(i, 4))
		if err := seg.Put(key, val); err != nil {
			t.Fatalf("put %d failed: %v", i, err)
		}
	}

	if seg.Entries() != 50 {
		t.Fatalf("expected 50 entries, got %d", seg.Entries())
	}

	for i := 0; i < 50; i++ {
		key := []byte("key-" + zeroPad(i, 4))
		val, err := seg.Get(key)
		if err != nil {
			t.Fatalf("get %d failed: %v", i, err)
		}
		expected := "value-" + zeroPad(i, 4)
		if string(val) != expected {
			t.Fatalf("expected '%s', got '%s'", expected, val)
		}
	}
}

func TestSegmentNotFound(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	_, err = seg.Get([]byte("nonexistent"))
	if err != ErrNotFound {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestSegmentHas(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	seg.Put([]byte("exists"), []byte("yes"))

	if !seg.Has([]byte("exists")) {
		t.Fatal("expected Has to return true")
	}
	if seg.Has([]byte("missing")) {
		t.Fatal("expected Has to return false")
	}
}

func TestSegmentDelete(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	seg.Put([]byte("delete-me"), []byte("value"))

	if !seg.Delete([]byte("delete-me")) {
		t.Fatal("delete should return true")
	}
	if seg.Has([]byte("delete-me")) {
		t.Fatal("key should be gone after delete")
	}
	if seg.Delete([]byte("delete-me")) {
		t.Fatal("second delete should return false")
	}
}

func TestSegmentFull(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 100)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	err = seg.Put([]byte("big-key-that-fills-segment"), make([]byte, 200))
	if err != ErrSegmentFull {
		t.Fatalf("expected ErrSegmentFull, got %v", err)
	}
}

func TestSegmentKeys(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	seg.Put([]byte("a"), []byte("1"))
	seg.Put([]byte("b"), []byte("2"))
	seg.Put([]byte("c"), []byte("3"))

	keys := seg.Keys()
	if len(keys) != 3 {
		t.Fatalf("expected 3 keys, got %d", len(keys))
	}
}

func TestSegmentScan(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	for i := 0; i < 5; i++ {
		seg.Put([]byte("scan-"+zeroPad(i, 2)), []byte("val-"+zeroPad(i, 2)))
	}

	count := 0
	seg.Scan(func(key, value []byte) bool {
		count++
		return true
	})
	if count != 5 {
		t.Fatalf("expected scan to visit 5, got %d", count)
	}
}

func TestSegmentScanEarlyStop(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	for i := 0; i < 10; i++ {
		seg.Put([]byte("scan-"+zeroPad(i, 2)), []byte("val"))
	}

	count := 0
	seg.Scan(func(key, value []byte) bool {
		count++
		return count < 3
	})
	if count != 3 {
		t.Fatalf("expected scan to stop at 3, got %d", count)
	}
}

func TestSegmentReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seg.dat")

	seg, err := NewSegment(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	seg.Put([]byte("persist"), []byte("data"))
	seg.Close()

	seg2, err := NewSegment(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg2.Close()

	val, err := seg2.Get([]byte("persist"))
	if err != nil {
		t.Fatal(err)
	}
	if string(val) != "data" {
		t.Fatalf("expected 'data', got '%s'", val)
	}
}

func TestSegmentClosedError(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	seg.Close()

	if err := seg.Put([]byte("k"), []byte("v")); err != ErrSegmentClosed {
		t.Fatalf("expected ErrSegmentClosed, got %v", err)
	}
}

// --- Commit 38: storage segment CRUD, scan, and recovery tests ---

func TestSegmentDeleteAndScan(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	seg.Put([]byte("keep1"), []byte("val1"))
	seg.Put([]byte("delete1"), []byte("val2"))
	seg.Put([]byte("keep2"), []byte("val3"))

	seg.Delete([]byte("delete1"))

	count := 0
	seg.Scan(func(key, value []byte) bool {
		if string(key) == "delete1" {
			t.Fatal("deleted key should not appear in scan")
		}
		count++
		return true
	})
	if count != 2 {
		t.Fatalf("expected 2, got %d", count)
	}
}

func TestSegmentReopenAfterDelete(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seg.dat")

	seg, err := NewSegment(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	seg.Put([]byte("a"), []byte("1"))
	seg.Put([]byte("b"), []byte("2"))
	seg.Delete([]byte("a"))
	seg.Close()

	seg2, err := NewSegment(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg2.Close()

	if seg2.Has([]byte("a")) {
		t.Fatal("deleted key should not exist after reopen")
	}
	val, err := seg2.Get([]byte("b"))
	if err != nil || string(val) != "2" {
		t.Fatal("non-deleted key should persist")
	}
}

func TestSegmentSize(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	initialSize := seg.Size()
	seg.Put([]byte("key"), []byte("value"))
	if seg.Size() <= initialSize {
		t.Fatal("size should increase after put")
	}
}

func TestSegmentKeysAfterDelete(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	seg.Put([]byte("x"), []byte("1"))
	seg.Put([]byte("y"), []byte("2"))
	seg.Put([]byte("z"), []byte("3"))
	seg.Delete([]byte("y"))

	keys := seg.Keys()
	if len(keys) != 2 {
		t.Fatalf("expected 2 keys after delete, got %d", len(keys))
	}
}

func TestSegmentPath(t *testing.T) {
	got := SegmentPath("/data", 5)
	expected := filepath.Join("/data", "seg-000005.dat")
	if got != expected {
		t.Fatalf("expected %s, got %s", expected, got)
	}
}

func TestSegmentCloseIdempotent(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	seg.Close()
	seg.Close() // second close should be safe
}

func TestSegmentScanClosed(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(filepath.Join(dir, "seg.dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	seg.Close()

	err = seg.Scan(func(key, value []byte) bool { return true })
	if err != ErrSegmentClosed {
		t.Fatalf("expected ErrSegmentClosed, got %v", err)
	}
}