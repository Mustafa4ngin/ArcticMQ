package tracing

import (
	"sync"
	"testing"
	"time"
)

func TestStartSpan(t *testing.T) {
	tr := NewTracer("test-service", 100)
	span := tr.StartSpan("operation")

	if span.Name != "operation" {
		t.Errorf("expected name 'operation', got %s", span.Name)
	}
	if span.Context.TraceID == "" {
		t.Error("TraceID should not be empty")
	}
	if span.Context.SpanID == "" {
		t.Error("SpanID should not be empty")
	}
	if span.Context.ParentID != "" {
		t.Error("root span should have empty ParentID")
	}
	if span.StartAt.IsZero() {
		t.Error("StartAt should be set")
	}
}

func TestSpanFinish(t *testing.T) {
	tr := NewTracer("test", 100)
	span := tr.StartSpan("op")
	time.Sleep(time.Millisecond)
	span.Finish()

	if span.Duration <= 0 {
		t.Error("Duration should be positive after Finish")
	}
	if span.EndAt.IsZero() {
		t.Error("EndAt should be set after Finish")
	}
	if span.Status != SpanStatusOK {
		t.Error("Status should be OK for normal finish")
	}
}

func TestSpanFinishWithError(t *testing.T) {
	tr := NewTracer("test", 100)
	span := tr.StartSpan("failing-op")
	span.FinishWithError()

	if span.Status != SpanStatusError {
		t.Errorf("expected SpanStatusError, got %d", span.Status)
	}
}

func TestSpanDoubleFinish(t *testing.T) {
	tr := NewTracer("test", 100)
	span := tr.StartSpan("op")
	span.Finish()
	d1 := span.Duration

	time.Sleep(time.Millisecond)
	span.Finish()

	if span.Duration != d1 {
		t.Error("double Finish should not change duration")
	}
}

func TestChildSpan(t *testing.T) {
	tr := NewTracer("test", 100)
	parent := tr.StartSpan("parent")
	child := tr.ChildSpan(parent, "child")

	if child.Context.TraceID != parent.Context.TraceID {
		t.Error("child should inherit parent TraceID")
	}
	if child.Context.ParentID != parent.Context.SpanID {
		t.Error("child ParentID should be parent SpanID")
	}
	if child.Context.SpanID == parent.Context.SpanID {
		t.Error("child should have its own SpanID")
	}
}

func TestSpanTags(t *testing.T) {
	tr := NewTracer("test", 100)
	span := tr.StartSpan("tagged")
	span.SetTag("component", "broker")
	span.SetTag("topic", "orders")

	if span.Tags["component"] != "broker" {
		t.Error("expected tag component=broker")
	}
	if span.Tags["topic"] != "orders" {
		t.Error("expected tag topic=orders")
	}
}

func TestSpanEvents(t *testing.T) {
	tr := NewTracer("test", 100)
	span := tr.StartSpan("evented")
	span.AddEvent("checkpoint", map[string]string{"stage": "start"})
	span.AddEvent("checkpoint", map[string]string{"stage": "end"})

	if len(span.Events) != 2 {
		t.Errorf("expected 2 events, got %d", len(span.Events))
	}
	if span.Events[0].Attrs["stage"] != "start" {
		t.Error("first event stage should be 'start'")
	}
}

func TestTracerMaxSpans(t *testing.T) {
	tr := NewTracer("test", 5)
	for i := 0; i < 10; i++ {
		tr.StartSpan("overflow")
	}

	tr.mu.Lock()
	count := len(tr.spans)
	tr.mu.Unlock()

	if count > 5 {
		t.Errorf("tracer should cap at maxSpans=5, got %d", count)
	}
}

func TestTracerConcurrent(t *testing.T) {
	tr := NewTracer("test", 1000)
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			span := tr.StartSpan("concurrent")
			span.SetTag("worker", "true")
			span.Finish()
		}()
	}
	wg.Wait()

	tr.mu.Lock()
	count := len(tr.spans)
	tr.mu.Unlock()

	if count != 100 {
		t.Errorf("expected 100 spans, got %d", count)
	}
}

func TestSpanIDsUnique(t *testing.T) {
	tr := NewTracer("test", 1000)
	ids := make(map[string]bool)
	for i := 0; i < 100; i++ {
		span := tr.StartSpan("unique")
		if ids[span.Context.SpanID] {
			t.Fatalf("duplicate SpanID: %s", span.Context.SpanID)
		}
		ids[span.Context.SpanID] = true
	}
}