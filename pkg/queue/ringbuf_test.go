package queue

import (
	"sync"
	"testing"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

func TestRingBufferWriteRead(t *testing.T) {
	rb := NewRingBuffer(16)
	msg := message.New("test", []byte("hello"))

	if err := rb.Write(msg); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	got, err := rb.Read()
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if got.ID != msg.ID {
		t.Fatalf("expected %s, got %s", msg.ID, got.ID)
	}
}

func TestRingBufferFull(t *testing.T) {
	rb := NewRingBuffer(4)
	for i := 0; i < 4; i++ {
		if err := rb.Write(message.New("test", []byte{byte(i)})); err != nil {
			t.Fatalf("write failed at %d: %v", i, err)
		}
	}
	if err := rb.Write(message.New("test", []byte("overflow"))); err != ErrBufferFull {
		t.Fatalf("expected ErrBufferFull, got %v", err)
	}
}

func TestRingBufferEmpty(t *testing.T) {
	rb := NewRingBuffer(16)
	_, err := rb.Read()
	if err != ErrBufferEmpty {
		t.Fatalf("expected ErrBufferEmpty, got %v", err)
	}
}

func TestRingBufferWrapAround(t *testing.T) {
	rb := NewRingBuffer(4)

	for cycle := 0; cycle < 5; cycle++ {
		for i := 0; i < 4; i++ {
			if err := rb.Write(message.New("test", []byte{byte(cycle*4 + i)})); err != nil {
				t.Fatalf("cycle %d write %d failed: %v", cycle, i, err)
			}
		}
		for i := 0; i < 4; i++ {
			if _, err := rb.Read(); err != nil {
				t.Fatalf("cycle %d read %d failed: %v", cycle, i, err)
			}
		}
	}
}

func TestRingBufferPeekAt(t *testing.T) {
	rb := NewRingBuffer(16)
	msgs := make([]*message.Message, 5)
	for i := 0; i < 5; i++ {
		msgs[i] = message.New("test", []byte{byte(i)})
		rb.Write(msgs[i])
	}

	for i := uint64(0); i < 5; i++ {
		got, err := rb.PeekAt(i)
		if err != nil {
			t.Fatalf("peek at %d failed: %v", i, err)
		}
		if got.ID != msgs[i].ID {
			t.Fatalf("peek at %d: expected %s, got %s", i, msgs[i].ID, got.ID)
		}
	}

	_, err := rb.PeekAt(5)
	if err != ErrBufferEmpty {
		t.Fatalf("expected ErrBufferEmpty for out of range peek, got %v", err)
	}
}

func TestRingBufferBatchWrite(t *testing.T) {
	rb := NewRingBuffer(8)
	msgs := make([]*message.Message, 5)
	for i := range msgs {
		msgs[i] = message.New("test", []byte{byte(i)})
	}

	n, err := rb.WriteBatch(msgs)
	if err != nil {
		t.Fatalf("batch write failed: %v", err)
	}
	if n != 5 {
		t.Fatalf("expected 5 written, got %d", n)
	}
	if rb.Len() != 5 {
		t.Fatalf("expected len 5, got %d", rb.Len())
	}
}

func TestRingBufferBatchWriteOverflow(t *testing.T) {
	rb := NewRingBuffer(4)
	msgs := make([]*message.Message, 6)
	for i := range msgs {
		msgs[i] = message.New("test", []byte{byte(i)})
	}

	n, err := rb.WriteBatch(msgs)
	if err != ErrBufferFull {
		t.Fatalf("expected ErrBufferFull, got %v", err)
	}
	if n != 4 {
		t.Fatalf("expected 4 written, got %d", n)
	}
}

func TestRingBufferBatchRead(t *testing.T) {
	rb := NewRingBuffer(16)
	for i := 0; i < 10; i++ {
		rb.Write(message.New("test", []byte{byte(i)}))
	}

	batch := rb.ReadBatch(5)
	if len(batch) != 5 {
		t.Fatalf("expected 5, got %d", len(batch))
	}
	if rb.Len() != 5 {
		t.Fatalf("expected 5 remaining, got %d", rb.Len())
	}
}

func TestRingBufferReset(t *testing.T) {
	rb := NewRingBuffer(16)
	for i := 0; i < 5; i++ {
		rb.Write(message.New("test", []byte{byte(i)}))
	}
	rb.Reset()
	if rb.Len() != 0 {
		t.Fatalf("expected 0 after reset, got %d", rb.Len())
	}
	if rb.WritePosition() != 0 || rb.ReadPosition() != 0 {
		t.Fatal("positions should be 0 after reset")
	}
}

func TestRingBufferPowerOf2(t *testing.T) {
	tests := []struct {
		input    int
		expected int
	}{
		{0, 1},
		{1, 1},
		{3, 4},
		{5, 8},
		{7, 8},
		{8, 8},
		{9, 16},
		{100, 128},
	}

	for _, tt := range tests {
		got := nextPowerOf2(tt.input)
		if got != tt.expected {
			t.Errorf("nextPowerOf2(%d) = %d, want %d", tt.input, got, tt.expected)
		}
	}
}

func TestRingBufferConcurrent(t *testing.T) {
	rb := NewRingBuffer(1024)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			for rb.IsFull() {
			}
			rb.Write(message.New("test", []byte{byte(i)}))
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		count := 0
		for count < 500 {
			if rb.IsEmpty() {
				continue
			}
			_, err := rb.Read()
			if err == nil {
				count++
			}
		}
	}()

	wg.Wait()
	if rb.Len() != 0 {
		t.Fatalf("expected 0 remaining, got %d", rb.Len())
	}
}

func TestRingBufferCapacity(t *testing.T) {
	rb := NewRingBuffer(7)
	if rb.Cap() != 8 {
		t.Fatalf("expected capacity 8 (next power of 2), got %d", rb.Cap())
	}
}

// --- Commit 37: ring buffer advanced tests ---

func TestRingBufferWrapAroundMultiCycle(t *testing.T) {
	rb := NewRingBuffer(8)

	for cycle := 0; cycle < 10; cycle++ {
		msgs := make([]*message.Message, 8)
		for i := 0; i < 8; i++ {
			msgs[i] = message.New("test", []byte{byte(cycle), byte(i)})
			if err := rb.Write(msgs[i]); err != nil {
				t.Fatalf("cycle %d write %d: %v", cycle, i, err)
			}
		}
		batch := rb.ReadBatch(8)
		if len(batch) != 8 {
			t.Fatalf("cycle %d: expected 8, got %d", cycle, len(batch))
		}
		for i, m := range batch {
			if m.ID != msgs[i].ID {
				t.Fatalf("cycle %d pos %d: ID mismatch", cycle, i)
			}
		}
	}
}

func TestRingBufferBatchWritePartial(t *testing.T) {
	rb := NewRingBuffer(4)
	// Fill 2 slots first
	rb.Write(message.New("test", []byte("pre1")))
	rb.Write(message.New("test", []byte("pre2")))

	msgs := make([]*message.Message, 4)
	for i := range msgs {
		msgs[i] = message.New("test", []byte{byte(i)})
	}

	n, err := rb.WriteBatch(msgs)
	if err != ErrBufferFull {
		t.Fatalf("expected ErrBufferFull, got %v", err)
	}
	if n != 2 {
		t.Fatalf("expected 2 partial written, got %d", n)
	}
}

func TestRingBufferBatchReadMoreThanAvailable(t *testing.T) {
	rb := NewRingBuffer(16)
	rb.Write(message.New("test", []byte("only")))

	batch := rb.ReadBatch(100)
	if len(batch) != 1 {
		t.Fatalf("expected 1, got %d", len(batch))
	}
}

func TestRingBufferPositions(t *testing.T) {
	rb := NewRingBuffer(8)
	if rb.WritePosition() != 0 || rb.ReadPosition() != 0 {
		t.Fatal("initial positions should be 0")
	}

	rb.Write(message.New("test", []byte("a")))
	rb.Write(message.New("test", []byte("b")))
	if rb.WritePosition() != 2 {
		t.Fatalf("expected write pos 2, got %d", rb.WritePosition())
	}

	rb.Read()
	if rb.ReadPosition() != 1 {
		t.Fatalf("expected read pos 1, got %d", rb.ReadPosition())
	}
}

func TestRingBufferResetClearsData(t *testing.T) {
	rb := NewRingBuffer(8)
	for i := 0; i < 5; i++ {
		rb.Write(message.New("test", []byte{byte(i)}))
	}
	rb.Read()
	rb.Read()
	rb.Reset()

	if !rb.IsEmpty() {
		t.Fatal("should be empty after reset")
	}
	if rb.Len() != 0 {
		t.Fatal("len should be 0 after reset")
	}

	// Verify we can write full capacity after reset
	for i := 0; i < 8; i++ {
		if err := rb.Write(message.New("test", []byte{byte(i)})); err != nil {
			t.Fatalf("write after reset failed at %d: %v", i, err)
		}
	}
}

func TestRingBufferPeekAtBoundary(t *testing.T) {
	rb := NewRingBuffer(4)
	for i := 0; i < 4; i++ {
		rb.Write(message.New("test", []byte{byte(i)}))
	}
	// Read 2, write 2 more (wraps)
	rb.Read()
	rb.Read()
	rb.Write(message.New("test", []byte{byte(10)}))
	rb.Write(message.New("test", []byte{byte(11)}))

	// Should be able to peek at all 4 elements
	for i := uint64(0); i < 4; i++ {
		_, err := rb.PeekAt(i)
		if err != nil {
			t.Fatalf("peek at offset %d failed: %v", i, err)
		}
	}
}

func TestRingBufferIsEmptyIsFull(t *testing.T) {
	rb := NewRingBuffer(4)
	if !rb.IsEmpty() {
		t.Fatal("new buffer should be empty")
	}
	if rb.IsFull() {
		t.Fatal("new buffer should not be full")
	}

	for i := 0; i < 4; i++ {
		rb.Write(message.New("test", []byte{byte(i)}))
	}
	if rb.IsEmpty() {
		t.Fatal("full buffer should not be empty")
	}
	if !rb.IsFull() {
		t.Fatal("buffer should be full")
	}
}

func TestRingBufferConcurrentReadWrite(t *testing.T) {
	rb := NewRingBuffer(256)
	var wg sync.WaitGroup
	total := 500

	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < total; i++ {
			for rb.IsFull() {
				// spin
			}
			rb.Write(message.New("test", []byte{byte(i)}))
		}
	}()

	go func() {
		defer wg.Done()
		read := 0
		for read < total {
			if !rb.IsEmpty() {
				if _, err := rb.Read(); err == nil {
					read++
				}
			}
		}
	}()

	wg.Wait()
	if rb.Len() != 0 {
		t.Fatalf("expected 0, got %d", rb.Len())
	}
}

func TestRingBufferBatchReadEmpty(t *testing.T) {
	rb := NewRingBuffer(8)
	batch := rb.ReadBatch(10)
	if len(batch) != 0 {
		t.Fatalf("expected 0 from empty buffer, got %d", len(batch))
	}
}

func TestRingBufferWriteBatchEmpty(t *testing.T) {
	rb := NewRingBuffer(8)
	n, err := rb.WriteBatch(nil)
	if err != nil || n != 0 {
		t.Fatalf("expected 0, nil for empty batch, got %d, %v", n, err)
	}
}