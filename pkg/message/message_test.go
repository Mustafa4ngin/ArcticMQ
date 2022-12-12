package message

import (
	"testing"
	"time"
)

func TestNewMessage(t *testing.T) {
	msg := New("orders", []byte("data"))
	if msg.Topic != "orders" {
		t.Fatalf("expected 'orders', got %s", msg.Topic)
	}
	if string(msg.Payload) != "data" {
		t.Fatalf("expected 'data', got %s", msg.Payload)
	}
	if msg.Priority != PriorityNormal {
		t.Fatalf("expected PriorityNormal, got %d", msg.Priority)
	}
	if msg.Status != StatusPending {
		t.Fatalf("expected StatusPending, got %d", msg.Status)
	}
	if len(msg.ID) == 0 {
		t.Fatal("ID should not be empty")
	}
}

func TestNewWithPriority(t *testing.T) {
	msg := NewWithPriority("x", []byte("y"), PriorityCritical)
	if msg.Priority != PriorityCritical {
		t.Fatalf("expected PriorityCritical, got %d", msg.Priority)
	}
}

func TestNewDelayed(t *testing.T) {
	msg := NewDelayed("x", []byte("y"), 10*time.Second)
	if msg.DeliverAt.Before(time.Now()) {
		t.Fatal("deliver time should be in the future")
	}
}

func TestHeaders(t *testing.T) {
	msg := New("x", []byte("y"))
	msg.SetHeader("key", "val")

	v, ok := msg.GetHeader("key")
	if !ok || v != "val" {
		t.Fatalf("expected val, got %s (ok=%v)", v, ok)
	}

	_, ok = msg.GetHeader("missing")
	if ok {
		t.Fatal("expected not found")
	}
}

func TestIsExpired(t *testing.T) {
	msg := New("x", []byte("y"))
	msg.ExpiresAt = time.Now().Add(-1 * time.Second)
	if !msg.IsExpired() {
		t.Fatal("should be expired")
	}

	msg.ExpiresAt = time.Now().Add(1 * time.Hour)
	if msg.IsExpired() {
		t.Fatal("should not be expired")
	}
}

func TestIsReady(t *testing.T) {
	msg := New("x", []byte("y"))
	if !msg.IsReady() {
		t.Fatal("message with past deliver time should be ready")
	}

	msg.DeliverAt = time.Now().Add(1 * time.Hour)
	if msg.IsReady() {
		t.Fatal("future deliver time should not be ready")
	}
}

func TestCanRetry(t *testing.T) {
	msg := New("x", []byte("y"))
	msg.MaxAttempts = 3
	msg.Attempts = 2
	if !msg.CanRetry() {
		t.Fatal("should be able to retry")
	}

	msg.Attempts = 3
	if msg.CanRetry() {
		t.Fatal("should not be able to retry at max attempts")
	}
}

func TestSize(t *testing.T) {
	msg := New("topic", []byte("payload"))
	size := msg.Size()
	if size <= 0 {
		t.Fatal("size should be positive")
	}
}

func TestClone(t *testing.T) {
	msg := New("topic", []byte("data"))
	msg.SetHeader("key", "val")

	clone := msg.Clone()
	if clone.ID != msg.ID {
		t.Fatal("clone should have same ID")
	}
	if &clone.Payload[0] == &msg.Payload[0] {
		t.Fatal("clone payload should be a separate copy")
	}

	clone.Payload[0] = 'X'
	if msg.Payload[0] == 'X' {
		t.Fatal("modifying clone should not affect original")
	}
}

func TestBatch(t *testing.T) {
	b := NewBatch("topic", New("topic", []byte("a")), New("topic", []byte("b")))
	if b.Len() != 2 {
		t.Fatalf("expected 2, got %d", b.Len())
	}

	b.Add(New("topic", []byte("c")))
	if b.Len() != 3 {
		t.Fatalf("expected 3, got %d", b.Len())
	}

	if b.TotalSize() <= 0 {
		t.Fatal("total size should be positive")
	}
}

func TestUniqueIDs(t *testing.T) {
	ids := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		msg := New("x", []byte("y"))
		if ids[msg.ID] {
			t.Fatalf("duplicate ID at iteration %d", i)
		}
		ids[msg.ID] = true
	}
}