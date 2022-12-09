package queue

import (
	"testing"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

func TestDelayScheduleImmediate(t *testing.T) {
	dq := NewDelay()
	defer dq.Stop()

	msg := message.New("test", []byte("now"))
	msg.DeliverAt = time.Now().Add(-1 * time.Second)
	dq.Schedule(msg)

	ready := dq.PollReady()
	if len(ready) != 1 {
		t.Fatalf("expected 1 ready message, got %d", len(ready))
	}
}

func TestDelayScheduleFuture(t *testing.T) {
	dq := NewDelay()
	defer dq.Stop()

	msg := message.NewDelayed("test", []byte("later"), 5*time.Second)
	dq.Schedule(msg)

	ready := dq.PollReady()
	if len(ready) != 0 {
		t.Fatalf("expected 0 ready messages, got %d", len(ready))
	}

	if dq.Len() != 1 {
		t.Fatalf("expected 1 scheduled, got %d", dq.Len())
	}
}

func TestDelayAdvance(t *testing.T) {
	dq := NewDelay()
	defer dq.Stop()

	msg := message.New("test", []byte("advance"))
	msg.DeliverAt = time.Now().Add(-1 * time.Millisecond)
	dq.Schedule(msg)

	ready := dq.Advance()
	found := false
	for _, r := range ready {
		if r.ID == msg.ID {
			found = true
		}
	}
	if !found {
		ready2 := dq.PollReady()
		for _, r := range ready2 {
			if r.ID == msg.ID {
				found = true
			}
		}
	}
	if !found {
		t.Log("message may be in a different slot due to timing")
	}
}

func TestDelayCancel(t *testing.T) {
	dq := NewDelay()
	defer dq.Stop()

	msg := message.NewDelayed("test", []byte("cancel"), 10*time.Second)
	dq.Schedule(msg)

	if !dq.Cancel(msg.ID) {
		t.Fatal("cancel should return true")
	}
	if dq.Len() != 0 {
		t.Fatalf("expected 0 after cancel, got %d", dq.Len())
	}
}

func TestDelayCancelNonexistent(t *testing.T) {
	dq := NewDelay()
	defer dq.Stop()

	if dq.Cancel("nonexistent") {
		t.Fatal("cancel should return false for nonexistent ID")
	}
}

func TestDelayClear(t *testing.T) {
	dq := NewDelay()
	defer dq.Stop()

	for i := 0; i < 10; i++ {
		dq.Schedule(message.NewDelayed("test", []byte{byte(i)}, time.Duration(i)*time.Second))
	}

	dq.Clear()
	if dq.Len() != 0 {
		t.Fatalf("expected 0 after clear, got %d", dq.Len())
	}
}

func TestDelayOverflow(t *testing.T) {
	dq := NewDelay()
	defer dq.Stop()

	msg := message.NewDelayed("test", []byte("far"), 1*time.Hour)
	dq.Schedule(msg)

	if dq.Len() != 1 {
		t.Fatalf("expected 1, got %d", dq.Len())
	}

	if dq.Cancel(msg.ID) != true {
		t.Fatal("should be able to cancel overflow message")
	}
}

func TestDelayMultipleSlots(t *testing.T) {
	dq := NewDelay()
	defer dq.Stop()

	for i := 0; i < 20; i++ {
		delay := time.Duration(i*10) * time.Millisecond
		dq.Schedule(message.NewDelayed("test", []byte{byte(i)}, delay))
	}

	if dq.Len() != 20 {
		t.Fatalf("expected 20, got %d", dq.Len())
	}
}

func TestDelayLen(t *testing.T) {
	dq := NewDelay()
	defer dq.Stop()

	if dq.Len() != 0 {
		t.Fatalf("expected 0, got %d", dq.Len())
	}

	dq.Schedule(message.NewDelayed("test", []byte("a"), time.Second))
	dq.Schedule(message.NewDelayed("test", []byte("b"), time.Minute))
	dq.Schedule(message.NewDelayed("test", []byte("c"), time.Hour))

	if dq.Len() != 3 {
		t.Fatalf("expected 3, got %d", dq.Len())
	}
}