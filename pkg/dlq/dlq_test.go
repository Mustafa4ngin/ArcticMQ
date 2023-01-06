package dlq

import (
	"testing"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

func TestDLQAdd(t *testing.T) {
	dlq := New(100, true)
	msg := message.New("orders", []byte("failed"))

	if err := dlq.Add(msg, "processing error", "null pointer"); err != nil {
		t.Fatal(err)
	}
	if dlq.Len() != 1 {
		t.Fatalf("expected 1, got %d", dlq.Len())
	}
}

func TestDLQDisabled(t *testing.T) {
	dlq := New(100, false)
	err := dlq.Add(message.New("x", []byte("y")), "err", "")
	if err != ErrDLQDisabled {
		t.Fatalf("expected ErrDLQDisabled, got %v", err)
	}
}

func TestDLQFull(t *testing.T) {
	dlq := New(2, true)
	dlq.Add(message.New("x", []byte("1")), "err", "")
	dlq.Add(message.New("x", []byte("2")), "err", "")

	err := dlq.Add(message.New("x", []byte("3")), "err", "")
	if err != ErrDLQFull {
		t.Fatalf("expected ErrDLQFull, got %v", err)
	}
}

func TestDLQPeek(t *testing.T) {
	dlq := New(100, true)
	dlq.Add(message.New("x", []byte("a")), "err", "")
	dlq.Add(message.New("x", []byte("b")), "err", "")
	dlq.Add(message.New("x", []byte("c")), "err", "")

	peeked := dlq.Peek(2)
	if len(peeked) != 2 {
		t.Fatalf("expected 2, got %d", len(peeked))
	}
	if dlq.Len() != 3 {
		t.Fatal("peek should not modify queue")
	}
}

func TestDLQRemove(t *testing.T) {
	dlq := New(100, true)
	msg := message.New("x", []byte("remove"))
	dlq.Add(msg, "err", "")

	if !dlq.Remove(msg.ID) {
		t.Fatal("remove should return true")
	}
	if dlq.Len() != 0 {
		t.Fatalf("expected 0, got %d", dlq.Len())
	}
	if dlq.Remove("nonexistent") {
		t.Fatal("should return false for nonexistent")
	}
}

func TestDLQRetryOne(t *testing.T) {
	dlq := New(100, true)
	msg := message.New("x", []byte("retry"))
	msg.Attempts = 2
	dlq.Add(msg, "err", "")

	retried, ok := dlq.RetryOne(msg.ID)
	if !ok {
		t.Fatal("retry should succeed")
	}
	if retried.Status != message.StatusPending {
		t.Fatal("retried message should be pending")
	}
	if retried.Attempts != 3 {
		t.Fatalf("expected attempts 3, got %d", retried.Attempts)
	}
	if dlq.Len() != 0 {
		t.Fatal("message should be removed from DLQ")
	}
}

func TestDLQRetryAll(t *testing.T) {
	dlq := New(100, true)
	for i := 0; i < 5; i++ {
		dlq.Add(message.New("x", []byte{byte(i)}), "err", "")
	}

	retried := dlq.RetryAll()
	if len(retried) != 5 {
		t.Fatalf("expected 5, got %d", len(retried))
	}
	if dlq.Len() != 0 {
		t.Fatal("DLQ should be empty after retry all")
	}
}

func TestDLQPurge(t *testing.T) {
	dlq := New(100, true)
	for i := 0; i < 10; i++ {
		dlq.Add(message.New("x", []byte{byte(i)}), "err", "")
	}

	purged := dlq.Purge()
	if purged != 10 {
		t.Fatalf("expected 10 purged, got %d", purged)
	}
	if dlq.Len() != 0 {
		t.Fatal("should be empty after purge")
	}

	stats := dlq.Stats()
	if stats.TotalDiscarded != 10 {
		t.Fatalf("expected 10 discarded, got %d", stats.TotalDiscarded)
	}
}

func TestDLQPurgeOlderThan(t *testing.T) {
	dlq := New(100, true)
	dlq.Add(message.New("x", []byte("old")), "err", "")
	time.Sleep(30 * time.Millisecond)
	dlq.Add(message.New("x", []byte("new")), "err", "")

	purged := dlq.PurgeOlderThan(20 * time.Millisecond)
	if purged != 1 {
		t.Fatalf("expected 1 purged, got %d", purged)
	}
	if dlq.Len() != 1 {
		t.Fatalf("expected 1 remaining, got %d", dlq.Len())
	}
}

func TestDLQFindByTopic(t *testing.T) {
	dlq := New(100, true)
	dlq.Add(message.New("orders", []byte("1")), "err", "")
	dlq.Add(message.New("events", []byte("2")), "err", "")
	dlq.Add(message.New("orders", []byte("3")), "err", "")

	found := dlq.FindByTopic("orders")
	if len(found) != 2 {
		t.Fatalf("expected 2, got %d", len(found))
	}
}

func TestDLQCountByReason(t *testing.T) {
	dlq := New(100, true)
	dlq.Add(message.New("x", []byte("1")), "timeout", "")
	dlq.Add(message.New("x", []byte("2")), "timeout", "")
	dlq.Add(message.New("x", []byte("3")), "parse_error", "")

	counts := dlq.CountByReason()
	if counts["timeout"] != 2 {
		t.Fatalf("expected 2 timeout, got %d", counts["timeout"])
	}
	if counts["parse_error"] != 1 {
		t.Fatalf("expected 1 parse_error, got %d", counts["parse_error"])
	}
}

func TestDLQStats(t *testing.T) {
	dlq := New(100, true)
	dlq.Add(message.New("x", []byte("1")), "err", "")
	dlq.Add(message.New("x", []byte("2")), "err", "")

	stats := dlq.Stats()
	if stats.TotalReceived != 2 {
		t.Fatalf("expected 2, got %d", stats.TotalReceived)
	}
	if stats.CurrentSize != 2 {
		t.Fatalf("expected 2, got %d", stats.CurrentSize)
	}
}

func TestRetryPolicyExponential(t *testing.T) {
	p := DefaultRetryPolicy()

	d0 := p.NextBackoff(0)
	d1 := p.NextBackoff(1)
	d2 := p.NextBackoff(2)

	if d0 != time.Second {
		t.Fatalf("attempt 0: expected 1s, got %v", d0)
	}
	if d1 != 2*time.Second {
		t.Fatalf("attempt 1: expected 2s, got %v", d1)
	}
	if d2 != 4*time.Second {
		t.Fatalf("attempt 2: expected 4s, got %v", d2)
	}
}

func TestRetryPolicyMaxBackoff(t *testing.T) {
	p := &RetryPolicy{
		MaxRetries:     10,
		InitialBackoff: time.Second,
		MaxBackoff:     10 * time.Second,
		Multiplier:     2.0,
		Strategy:       BackoffExponential,
	}

	d := p.NextBackoff(20)
	if d > 10*time.Second {
		t.Fatalf("should cap at max backoff, got %v", d)
	}
}

func TestRetryPolicyFixed(t *testing.T) {
	p := &RetryPolicy{
		MaxRetries:     5,
		InitialBackoff: 500 * time.Millisecond,
		MaxBackoff:     time.Minute,
		Strategy:       BackoffFixed,
	}

	for i := 0; i < 5; i++ {
		d := p.NextBackoff(i)
		if d != 500*time.Millisecond {
			t.Fatalf("attempt %d: expected 500ms, got %v", i, d)
		}
	}
}

func TestRetryPolicyLinear(t *testing.T) {
	p := &RetryPolicy{
		MaxRetries:     5,
		InitialBackoff: time.Second,
		MaxBackoff:     time.Minute,
		Strategy:       BackoffLinear,
	}

	d1 := p.NextBackoff(1)
	d2 := p.NextBackoff(2)

	if d1 != 2*time.Second {
		t.Fatalf("attempt 1: expected 2s, got %v", d1)
	}
	if d2 != 3*time.Second {
		t.Fatalf("attempt 2: expected 3s, got %v", d2)
	}
}

func TestRetryPolicyShouldRetry(t *testing.T) {
	p := DefaultRetryPolicy()

	msg := message.New("x", []byte("test"))
	msg.Attempts = 3
	if !p.ShouldRetry(msg) {
		t.Fatal("should allow retry at attempt 3")
	}

	msg.Attempts = 5
	if p.ShouldRetry(msg) {
		t.Fatal("should not allow retry at max attempts")
	}
}

func TestRetryPolicyPrepareRetry(t *testing.T) {
	p := DefaultRetryPolicy()
	msg := message.New("test", []byte("data"))
	msg.Attempts = 1

	retried := p.PrepareRetry(msg)
	if retried.Attempts != 2 {
		t.Fatalf("expected 2, got %d", retried.Attempts)
	}
	if retried.Status != message.StatusPending {
		t.Fatal("should be pending")
	}
	if retried.DeliverAt.Before(time.Now()) {
		t.Fatal("deliver time should be in the future")
	}
}

func TestRetryManagerSubmitAndPoll(t *testing.T) {
	dlqInst := New(100, true)
	policy := &RetryPolicy{
		MaxRetries:     3,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     10 * time.Millisecond,
		Multiplier:     1.0,
		Strategy:       BackoffFixed,
	}
	rm := NewRetryManager(policy, dlqInst)

	msg := message.New("test", []byte("retry me"))
	rm.Submit(msg, "test error")

	if rm.PendingCount() != 1 {
		t.Fatalf("expected 1 pending, got %d", rm.PendingCount())
	}

	time.Sleep(5 * time.Millisecond)
	ready := rm.PollReady()
	if len(ready) != 1 {
		t.Fatalf("expected 1 ready, got %d", len(ready))
	}
}

func TestRetryManagerMaxRetriesToDLQ(t *testing.T) {
	dlqInst := New(100, true)
	policy := &RetryPolicy{
		MaxRetries:     2,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     time.Millisecond,
		Multiplier:     1.0,
		Strategy:       BackoffFixed,
	}
	rm := NewRetryManager(policy, dlqInst)

	msg := message.New("test", []byte("exhausted"))
	msg.Attempts = 2 // already at max

	rm.Submit(msg, "final failure")

	if rm.PendingCount() != 0 {
		t.Fatal("should not be in pending")
	}
	if dlqInst.Len() != 1 {
		t.Fatal("should be in DLQ")
	}
}

func TestRetryManagerCancel(t *testing.T) {
	dlqInst := New(100, true)
	policy := DefaultRetryPolicy()
	rm := NewRetryManager(policy, dlqInst)

	msg := message.New("test", []byte("cancel me"))
	rm.Submit(msg, "err")

	if !rm.Cancel(msg.ID) {
		t.Fatal("cancel should return true")
	}
	if rm.PendingCount() != 0 {
		t.Fatal("should be empty after cancel")
	}
}

// --- Commit 34: DLQ index consistency, purge, retry edge case tests ---

func TestDLQIndexConsistencyAfterRemove(t *testing.T) {
	dlq := New(100, true)
	msgs := make([]*message.Message, 5)
	for i := 0; i < 5; i++ {
		msgs[i] = message.New("test", []byte{byte(i)})
		dlq.Add(msgs[i], "err", "")
	}

	// Remove middle element, check remaining are findable
	dlq.Remove(msgs[2].ID)

	for i, m := range msgs {
		if i == 2 {
			continue
		}
		_, ok := dlq.RetryOne(m.ID)
		if !ok {
			t.Fatalf("message %d should still be retrievable after removing index 2", i)
		}
	}
}

func TestDLQRemoveUpdatesIndexCorrectly(t *testing.T) {
	dlq := New(100, true)
	m1 := message.New("t", []byte("1"))
	m2 := message.New("t", []byte("2"))
	m3 := message.New("t", []byte("3"))

	dlq.Add(m1, "err", "")
	dlq.Add(m2, "err", "")
	dlq.Add(m3, "err", "")

	// Remove first, then verify others still accessible
	dlq.Remove(m1.ID)
	if dlq.Len() != 2 {
		t.Fatalf("expected 2, got %d", dlq.Len())
	}

	// Both m2 and m3 should still be retrievable
	found := false
	for _, dm := range dlq.Peek(10) {
		if dm.Original.ID == m2.ID || dm.Original.ID == m3.ID {
			found = true
		}
	}
	if !found {
		t.Fatal("remaining messages should be accessible")
	}
}

func TestDLQPurgeOlderThanKeepsRecent(t *testing.T) {
	dlq := New(100, true)
	dlq.Add(message.New("old", []byte("ancient")), "err", "")
	time.Sleep(50 * time.Millisecond)

	recentMsg := message.New("new", []byte("recent"))
	dlq.Add(recentMsg, "err", "")

	purged := dlq.PurgeOlderThan(30 * time.Millisecond)
	if purged != 1 {
		t.Fatalf("expected 1 purged, got %d", purged)
	}
	if dlq.Len() != 1 {
		t.Fatalf("expected 1 remaining, got %d", dlq.Len())
	}

	// Verify index is valid for remaining message
	_, ok := dlq.RetryOne(recentMsg.ID)
	if !ok {
		t.Fatal("recent message should be retrievable after purge")
	}
}

func TestDLQRetryAllClearsIndex(t *testing.T) {
	dlq := New(100, true)
	for i := 0; i < 5; i++ {
		dlq.Add(message.New("t", []byte{byte(i)}), "err", "")
	}

	retried := dlq.RetryAll()
	if len(retried) != 5 {
		t.Fatalf("expected 5, got %d", len(retried))
	}

	// Adding new messages after RetryAll should work correctly
	newMsg := message.New("t", []byte("new"))
	if err := dlq.Add(newMsg, "err", ""); err != nil {
		t.Fatalf("should be able to add after retry all: %v", err)
	}
	if dlq.Len() != 1 {
		t.Fatalf("expected 1 after re-add, got %d", dlq.Len())
	}
}

func TestDLQCountByReasonEmpty(t *testing.T) {
	dlq := New(100, true)
	counts := dlq.CountByReason()
	if len(counts) != 0 {
		t.Fatalf("expected 0 reasons, got %d", len(counts))
	}
}

func TestDLQFindByTopicEmpty(t *testing.T) {
	dlq := New(100, true)
	found := dlq.FindByTopic("nonexistent")
	if len(found) != 0 {
		t.Fatalf("expected 0, got %d", len(found))
	}
}

func TestDLQFullThenRemoveAndAdd(t *testing.T) {
	dlq := New(3, true)
	msgs := make([]*message.Message, 3)
	for i := 0; i < 3; i++ {
		msgs[i] = message.New("t", []byte{byte(i)})
		dlq.Add(msgs[i], "err", "")
	}

	if err := dlq.Add(message.New("t", []byte("overflow")), "err", ""); err != ErrDLQFull {
		t.Fatal("expected ErrDLQFull")
	}

	dlq.Remove(msgs[0].ID)
	if err := dlq.Add(message.New("t", []byte("new")), "err", ""); err != nil {
		t.Fatalf("should succeed after remove: %v", err)
	}
}

func TestDLQStatsAfterOperations(t *testing.T) {
	dlq := New(100, true)
	dlq.Add(message.New("t", []byte("1")), "err", "")
	dlq.Add(message.New("t", []byte("2")), "err", "")

	m3 := message.New("t", []byte("3"))
	dlq.Add(m3, "err", "")
	dlq.RetryOne(m3.ID)
	dlq.Purge()

	stats := dlq.Stats()
	if stats.TotalReceived != 3 {
		t.Fatalf("expected 3 received, got %d", stats.TotalReceived)
	}
	if stats.TotalRetried != 1 {
		t.Fatalf("expected 1 retried, got %d", stats.TotalRetried)
	}
	if stats.TotalDiscarded != 2 {
		t.Fatalf("expected 2 discarded, got %d", stats.TotalDiscarded)
	}
}

func TestRetryPolicyJittered(t *testing.T) {
	p := &RetryPolicy{
		MaxRetries:     5,
		InitialBackoff: time.Second,
		MaxBackoff:     time.Minute,
		Multiplier:     2.0,
		Strategy:       BackoffJittered,
	}

	d1 := p.NextBackoff(1)
	if d1 < time.Second || d1 > 10*time.Second {
		t.Fatalf("jittered backoff out of range: %v", d1)
	}
}

func TestRetryManagerPollReadyNoPending(t *testing.T) {
	dlqInst := New(100, true)
	rm := NewRetryManager(DefaultRetryPolicy(), dlqInst)

	ready := rm.PollReady()
	if ready != nil {
		t.Fatal("expected nil when no pending entries")
	}
}

func TestRetryManagerCancelNonexistent(t *testing.T) {
	dlqInst := New(100, true)
	rm := NewRetryManager(DefaultRetryPolicy(), dlqInst)

	if rm.Cancel("ghost-id") {
		t.Fatal("cancel should return false for nonexistent")
	}
}