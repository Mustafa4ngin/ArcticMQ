package storage

import (
	"path/filepath"
	"testing"
	"time"
)

func TestIndexAppendLookup(t *testing.T) {
	idx, err := NewIndex(filepath.Join(t.TempDir(), "test.idx"))
	if err != nil {
		t.Fatal(err)
	}

	idx.Append(0, time.Now().UnixNano(), 100)
	idx.Append(100, time.Now().UnixNano(), 200)

	entry, ok := idx.Lookup(0)
	if !ok {
		t.Fatal("expected to find offset 0")
	}
	if entry.Size != 100 {
		t.Fatalf("expected size 100, got %d", entry.Size)
	}
}

func TestIndexLookupMissing(t *testing.T) {
	idx, err := NewIndex(filepath.Join(t.TempDir(), "test.idx"))
	if err != nil {
		t.Fatal(err)
	}

	_, ok := idx.Lookup(999)
	if ok {
		t.Fatal("should not find nonexistent offset")
	}
}

func TestIndexFindByTimestamp(t *testing.T) {
	idx, err := NewIndex(filepath.Join(t.TempDir(), "test.idx"))
	if err != nil {
		t.Fatal(err)
	}

	base := time.Now().UnixNano()
	for i := int64(0); i < 10; i++ {
		idx.Append(i*100, base+i*1000000, uint32(50+i))
	}

	results := idx.FindByTimestamp(base + 5*1000000)
	if len(results) != 5 {
		t.Fatalf("expected 5 results, got %d", len(results))
	}
}

func TestIndexRange(t *testing.T) {
	idx, err := NewIndex(filepath.Join(t.TempDir(), "test.idx"))
	if err != nil {
		t.Fatal(err)
	}

	for i := int64(0); i < 10; i++ {
		idx.Append(i*100, time.Now().UnixNano(), 50)
	}

	results := idx.Range(200, 500)
	if len(results) != 4 {
		t.Fatalf("expected 4 in range [200,500], got %d", len(results))
	}
}

func TestIndexLen(t *testing.T) {
	idx, err := NewIndex(filepath.Join(t.TempDir(), "test.idx"))
	if err != nil {
		t.Fatal(err)
	}

	if idx.Len() != 0 {
		t.Fatal("expected 0")
	}
	idx.Append(0, 0, 10)
	if idx.Len() != 1 {
		t.Fatal("expected 1")
	}
}

func TestIndexLastOffset(t *testing.T) {
	idx, err := NewIndex(filepath.Join(t.TempDir(), "test.idx"))
	if err != nil {
		t.Fatal(err)
	}

	if idx.LastOffset() != -1 {
		t.Fatal("expected -1 for empty index")
	}

	idx.Append(100, 0, 10)
	idx.Append(200, 0, 10)

	if idx.LastOffset() != 200 {
		t.Fatalf("expected 200, got %d", idx.LastOffset())
	}
}

func TestIndexTruncateAfter(t *testing.T) {
	idx, err := NewIndex(filepath.Join(t.TempDir(), "test.idx"))
	if err != nil {
		t.Fatal(err)
	}

	for i := int64(0); i < 10; i++ {
		idx.Append(i*100, 0, 10)
	}

	removed := idx.TruncateAfter(400)
	if removed != 5 {
		t.Fatalf("expected 5 removed, got %d", removed)
	}
	if idx.Len() != 5 {
		t.Fatalf("expected 5 remaining, got %d", idx.Len())
	}
}

func TestIndexSaveAndLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.idx")
	idx, _ := NewIndex(path)

	for i := int64(0); i < 20; i++ {
		idx.Append(i*50, time.Now().UnixNano(), uint32(10+i))
	}

	if err := idx.Save(); err != nil {
		t.Fatal(err)
	}

	idx2, err := NewIndex(path)
	if err != nil {
		t.Fatal(err)
	}

	if idx2.Len() != 20 {
		t.Fatalf("expected 20 entries after reload, got %d", idx2.Len())
	}

	entry, ok := idx2.Lookup(500)
	if !ok {
		t.Fatal("expected to find offset 500 after reload")
	}
	if entry.Size != 20 {
		t.Fatalf("expected size 20, got %d", entry.Size)
	}
}

func TestIndexTruncateNone(t *testing.T) {
	idx, _ := NewIndex(filepath.Join(t.TempDir(), "test.idx"))
	for i := int64(0); i < 5; i++ {
		idx.Append(i*10, 0, 10)
	}

	removed := idx.TruncateAfter(1000)
	if removed != 0 {
		t.Fatalf("expected 0 removed, got %d", removed)
	}
}