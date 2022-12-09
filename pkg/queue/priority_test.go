package queue

import (
	"testing"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

func TestPriorityOrdering(t *testing.T) {
	pq := NewPriority(100)

	low := message.NewWithPriority("test", []byte("low"), message.PriorityLow)
	high := message.NewWithPriority("test", []byte("high"), message.PriorityHigh)
	normal := message.NewWithPriority("test", []byte("normal"), message.PriorityNormal)
	crit := message.NewWithPriority("test", []byte("crit"), message.PriorityCritical)

	pq.Enqueue(low)
	pq.Enqueue(high)
	pq.Enqueue(normal)
	pq.Enqueue(crit)

	got := pq.Dequeue()
	if got.Priority != message.PriorityCritical {
		t.Fatalf("expected Critical, got %d", got.Priority)
	}
	got = pq.Dequeue()
	if got.Priority != message.PriorityHigh {
		t.Fatalf("expected High, got %d", got.Priority)
	}
	got = pq.Dequeue()
	if got.Priority != message.PriorityNormal {
		t.Fatalf("expected Normal, got %d", got.Priority)
	}
	got = pq.Dequeue()
	if got.Priority != message.PriorityLow {
		t.Fatalf("expected Low, got %d", got.Priority)
	}
}

func TestPrioritySamePrioFIFO(t *testing.T) {
	pq := NewPriority(100)

	first := message.NewWithPriority("test", []byte("first"), message.PriorityNormal)
	first.CreatedAt = time.Now().Add(-2 * time.Second)
	second := message.NewWithPriority("test", []byte("second"), message.PriorityNormal)
	second.CreatedAt = time.Now().Add(-1 * time.Second)
	third := message.NewWithPriority("test", []byte("third"), message.PriorityNormal)

	pq.Enqueue(third)
	pq.Enqueue(first)
	pq.Enqueue(second)

	got := pq.Dequeue()
	if string(got.Payload) != "first" {
		t.Fatalf("expected first (oldest), got %s", string(got.Payload))
	}
}

func TestPriorityEmpty(t *testing.T) {
	pq := NewPriority(100)
	if pq.Dequeue() != nil {
		t.Fatal("expected nil from empty queue")
	}
	if pq.Peek() != nil {
		t.Fatal("expected nil peek from empty queue")
	}
}

func TestPriorityFull(t *testing.T) {
	pq := NewPriority(16)
	for i := 0; i < 16; i++ {
		if !pq.Enqueue(message.New("test", []byte{byte(i)})) {
			t.Fatalf("enqueue failed at %d", i)
		}
	}
	if pq.Enqueue(message.New("test", []byte("overflow"))) {
		t.Fatal("expected enqueue to fail on full queue")
	}
}

func TestPriorityPeek(t *testing.T) {
	pq := NewPriority(100)
	msg := message.NewWithPriority("test", []byte("peek"), message.PriorityHigh)
	pq.Enqueue(msg)

	peeked := pq.Peek()
	if peeked.ID != msg.ID {
		t.Fatalf("peek returned wrong message")
	}
	if pq.Len() != 1 {
		t.Fatalf("peek should not remove item")
	}
}

func TestPriorityRemove(t *testing.T) {
	pq := NewPriority(100)
	msgs := make([]*message.Message, 5)
	for i := 0; i < 5; i++ {
		msgs[i] = message.New("test", []byte{byte(i)})
		pq.Enqueue(msgs[i])
	}

	if !pq.Remove(msgs[2].ID) {
		t.Fatal("remove should return true for existing message")
	}
	if pq.Len() != 4 {
		t.Fatalf("expected 4 after remove, got %d", pq.Len())
	}
	if pq.Remove("nonexistent") {
		t.Fatal("remove should return false for missing message")
	}
}

func TestPriorityClear(t *testing.T) {
	pq := NewPriority(100)
	for i := 0; i < 10; i++ {
		pq.Enqueue(message.New("test", []byte{byte(i)}))
	}
	pq.Clear()
	if pq.Len() != 0 {
		t.Fatalf("expected 0 after clear, got %d", pq.Len())
	}
}

func TestPriorityDrainByPriority(t *testing.T) {
	pq := NewPriority(100)

	for i := 0; i < 5; i++ {
		pq.Enqueue(message.NewWithPriority("test", []byte("low"), message.PriorityLow))
	}
	for i := 0; i < 3; i++ {
		pq.Enqueue(message.NewWithPriority("test", []byte("high"), message.PriorityHigh))
	}
	for i := 0; i < 2; i++ {
		pq.Enqueue(message.NewWithPriority("test", []byte("crit"), message.PriorityCritical))
	}

	drained := pq.DrainByPriority(message.PriorityHigh, 10)
	if len(drained) != 5 {
		t.Fatalf("expected 5 high+ priority messages, got %d", len(drained))
	}
	if pq.Len() != 5 {
		t.Fatalf("expected 5 remaining, got %d", pq.Len())
	}
}

func TestPriorityLargeScale(t *testing.T) {
	pq := NewPriority(10000)
	priorities := []message.Priority{
		message.PriorityLow, message.PriorityNormal,
		message.PriorityHigh, message.PriorityCritical,
	}

	for i := 0; i < 1000; i++ {
		prio := priorities[i%4]
		pq.Enqueue(message.NewWithPriority("test", []byte{byte(i)}, prio))
	}

	if pq.Len() != 1000 {
		t.Fatalf("expected 1000, got %d", pq.Len())
	}

	lastPrio := message.PriorityCritical
	for i := 0; i < 1000; i++ {
		m := pq.Dequeue()
		if m == nil {
			t.Fatalf("unexpected nil at position %d", i)
		}
		if m.Priority > lastPrio {
			t.Fatalf("heap violation at position %d: got %d after %d", i, m.Priority, lastPrio)
		}
		lastPrio = m.Priority
	}
}