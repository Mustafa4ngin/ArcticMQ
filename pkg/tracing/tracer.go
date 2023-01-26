package tracing

import (
	"encoding/binary"
	"encoding/hex"
	"sync"
	"sync/atomic"
	"time"
)

// SpanContext carries trace identification across boundaries.
type SpanContext struct {
	TraceID  string
	SpanID   string
	ParentID string
}

// Span represents a timed operation within a trace.
type Span struct {
	mu       sync.Mutex
	Context  SpanContext
	Name     string
	StartAt  time.Time
	EndAt    time.Time
	Duration time.Duration
	Status   SpanStatus
	Tags     map[string]string
	Events   []SpanEvent
	finished bool
}

// SpanStatus represents the outcome of a span.
type SpanStatus uint8

const (
	SpanStatusOK    SpanStatus = 0
	SpanStatusError SpanStatus = 1
)

// SpanEvent is a timestamped annotation within a span.
type SpanEvent struct {
	Name      string
	Timestamp time.Time
	Attrs     map[string]string
}

// Tracer manages spans and traces.
type Tracer struct {
	mu          sync.Mutex
	spans       []*Span
	maxSpans    int
	idCounter   uint64
	serviceName string
}

// NewTracer creates a new tracer.
func NewTracer(serviceName string, maxSpans int) *Tracer {
	if maxSpans <= 0 {
		maxSpans = 10000
	}
	return &Tracer{
		spans:       make([]*Span, 0, 64),
		maxSpans:    maxSpans,
		serviceName: serviceName,
	}
}

// StartSpan begins a new span.
func (t *Tracer) StartSpan(name string) *Span {
	return t.StartSpanWithParent(name, "")
}

// StartSpanWithParent begins a new span with a parent.
func (t *Tracer) StartSpanWithParent(name, parentID string) *Span {
	traceID := t.generateID()
	if parentID != "" {
		// Inherit trace ID context would go here
	}

	span := &Span{
		Context: SpanContext{
			TraceID:  traceID,
			SpanID:   t.generateID(),
			ParentID: parentID,
		},
		Name:    name,
		StartAt: time.Now(),
		Tags:    make(map[string]string),
	}

	t.mu.Lock()
	if len(t.spans) < t.maxSpans {
		t.spans = append(t.spans, span)
	}
	t.mu.Unlock()

	return span
}

// ChildSpan creates a child span from a parent span.
func (t *Tracer) ChildSpan(parent *Span, name string) *Span {
	span := &Span{
		Context: SpanContext{
			TraceID:  parent.Context.TraceID,
			SpanID:   t.generateID(),
			ParentID: parent.Context.SpanID,
		},
		Name:    name,
		StartAt: time.Now(),
		Tags:    make(map[string]string),
	}

	t.mu.Lock()
	if len(t.spans) < t.maxSpans {
		t.spans = append(t.spans, span)
	}
	t.mu.Unlock()

	return span
}

// Finish completes a span.
func (s *Span) Finish() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.finished {
		return
	}
	s.finished = true
	s.EndAt = time.Now()
	s.Duration = s.EndAt.Sub(s.StartAt)
}

// FinishWithError completes a span with error status.
func (s *Span) FinishWithError() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.finished {
		return
	}
	s.finished = true
	s.EndAt = time.Now()
	s.Duration = s.EndAt.Sub(s.StartAt)
	s.Status = SpanStatusError
}

// SetTag adds a tag to the span.
func (s *Span) SetTag(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Tags[key] = value
}

// AddEvent adds an event to the span.
func (s *Span) AddEvent(name string, attrs map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.Events = append(s.Events, SpanEvent{
		Name:      name,
		Timestamp: time.Now(),
		Attrs:     attrs,
	})
}

// SpanCount returns the number of recorded spans.
func (t *Tracer) SpanCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.spans)
}

// FlushSpans returns and clears all recorded spans.
func (t *Tracer) FlushSpans() []*Span {
	t.mu.Lock()
	defer t.mu.Unlock()

	spans := t.spans
	t.spans = make([]*Span, 0, 64)
	return spans
}

func (t *Tracer) generateID() string {
	seq := atomic.AddUint64(&t.idCounter, 1)
	ts := uint64(time.Now().UnixNano())
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], ts)
	binary.BigEndian.PutUint64(b[8:], seq)
	return hex.EncodeToString(b[:])
}

// ServiceName returns the tracer's service name.
func (t *Tracer) ServiceName() string {
	return t.serviceName
}