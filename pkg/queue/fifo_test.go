package queue

import (
	"sync"
	"testing"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

func TestFIFOEnqueueDequeue(t *testing.T) {
	q := NewFIFO(16)
	msg := message.New("test", []byte("hello"))
	q.Enqueue(msg)

	got := q.Dequeue()
	if got == nil || got.ID != msg.ID {
		t.Fatalf("expected message %s, got %v", msg.ID, got)
	}
}

func TestFIFOOrdering(t *testing.T) {
	q := NewFIFO(16)
	ids := make([]string, 10)
	for i := 0; i < 10; i++ {
		m := message.New("test", []byte{byte(i)})
		ids[i] = m.ID
		q.Enqueue(m)
	}

	for i := 0; i < 10; i++ {
		got := q.Dequeue()
		if got.ID != ids[i] {
			t.Errorf("position %d: expected %s, got %s", i, ids[i], got.ID)
		}
	}
}

func TestFIFOEmptyDequeue(t *testing.T) {
	q := NewFIFO(16)
	if got := q.Dequeue(); got != nil {
		t.Fatalf("expected nil from empty queue, got %v", got)
	}
}

func TestFIFOPeek(t *testing.T) {
	q := NewFIFO(16)
	msg := message.New("test", []byte("peek"))
	q.Enqueue(msg)

	peeked := q.Peek()
	if peeked.ID != msg.ID {
		t.Fatalf("peek returned wrong message")
	}
	if q.Len() != 1 {
		t.Fatalf("peek should not remove the message")
	}
}

func TestFIFOGrow(t *testing.T) {
	q := NewFIFO(16)
	for i := 0; i < 100; i++ {
		q.Enqueue(message.New("test", []byte{byte(i)}))
	}
	if q.Len() != 100 {
		t.Fatalf("expected 100, got %d", q.Len())
	}

	for i := 0; i < 100; i++ {
		if q.Dequeue() == nil {
			t.Fatalf("dequeue failed at position %d", i)
		}
	}
}

func TestFIFOWrapAround(t *testing.T) {
	q := NewFIFO(16)
	for i := 0; i < 10; i++ {
		q.Enqueue(message.New("test", []byte{byte(i)}))
	}
	for i := 0; i < 8; i++ {
		q.Dequeue()
	}
	for i := 0; i < 10; i++ {
		q.Enqueue(message.New("test", []byte{byte(i + 10)}))
	}
	if q.Len() != 12 {
		t.Fatalf("expected 12, got %d", q.Len())
	}
}

func TestFIFOClear(t *testing.T) {
	q := NewFIFO(16)
	for i := 0; i < 5; i++ {
		q.Enqueue(message.New("test", []byte("x")))
	}
	q.Clear()
	if q.Len() != 0 {
		t.Fatalf("expected 0 after clear, got %d", q.Len())
	}
	if q.Dequeue() != nil {
		t.Fatalf("expected nil after clear")
	}
}

func TestFIFODrain(t *testing.T) {
	q := NewFIFO(16)
	for i := 0; i < 10; i++ {
		q.Enqueue(message.New("test", []byte{byte(i)}))
	}

	batch := q.Drain(5)
	if len(batch) != 5 {
		t.Fatalf("expected 5, got %d", len(batch))
	}
	if q.Len() != 5 {
		t.Fatalf("expected 5 remaining, got %d", q.Len())
	}
}

func TestFIFODrainAll(t *testing.T) {
	q := NewFIFO(16)
	for i := 0; i < 3; i++ {
		q.Enqueue(message.New("test", []byte{byte(i)}))
	}

	batch := q.Drain(100)
	if len(batch) != 3 {
		t.Fatalf("expected 3, got %d", len(batch))
	}
	if q.Len() != 0 {
		t.Fatalf("expected 0, got %d", q.Len())
	}
}

func TestFIFOIsEmptyIsFull(t *testing.T) {
	q := NewFIFO(16)
	if !q.IsEmpty() {
		t.Fatal("new queue should be empty")
	}
	q.Enqueue(message.New("test", []byte("x")))
	if q.IsEmpty() {
		t.Fatal("queue with items should not be empty")
	}
}

func TestFIFOConcurrent(t *testing.T) {
	q := NewFIFO(16)
	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				q.Enqueue(message.New("test", []byte{byte(n), byte(j)}))
			}
		}(i)
	}
	wg.Wait()

	if q.Len() != 1000 {
		t.Fatalf("expected 1000, got %d", q.Len())
	}

	var wg2 sync.WaitGroup
	count := 0
	var mu sync.Mutex
	for i := 0; i < 10; i++ {
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			for {
				m := q.Dequeue()
				if m == nil {
					return
				}
				mu.Lock()
				count++
				mu.Unlock()
			}
		}()
	}
	wg2.Wait()

	if count != 1000 {
		t.Fatalf("expected to dequeue 1000, got %d", count)
	}
}