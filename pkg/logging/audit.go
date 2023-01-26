package logging

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// AuditAction represents an administrative action type.
type AuditAction string

const (
	AuditTopicCreated  AuditAction = "topic.created"
	AuditTopicDeleted  AuditAction = "topic.deleted"
	AuditGroupCreated  AuditAction = "group.created"
	AuditGroupDeleted  AuditAction = "group.deleted"
	AuditConfigChanged AuditAction = "config.changed"
	AuditAuthLogin     AuditAction = "auth.login"
	AuditAuthLogout    AuditAction = "auth.logout"
	AuditAuthFailed    AuditAction = "auth.failed"
)

// AuditEntry represents a single audit log record.
type AuditEntry struct {
	Timestamp time.Time
	Action    AuditAction
	Actor     string
	Resource  string
	Details   map[string]string
}

// AuditLogger records administrative operations.
type AuditLogger struct {
	mu      sync.Mutex
	output  io.Writer
	entries []AuditEntry
	maxSize int
}

// NewAuditLogger creates a new audit logger.
func NewAuditLogger(output io.Writer, maxSize int) *AuditLogger {
	if maxSize <= 0 {
		maxSize = 10000
	}
	return &AuditLogger{
		output:  output,
		entries: make([]AuditEntry, 0, 64),
		maxSize: maxSize,
	}
}

// Log records an audit entry.
func (al *AuditLogger) Log(action AuditAction, actor, resource string, details map[string]string) {
	al.mu.Lock()
	defer al.mu.Unlock()

	entry := AuditEntry{
		Timestamp: time.Now(),
		Action:    action,
		Actor:     actor,
		Resource:  resource,
		Details:   details,
	}

	if len(al.entries) >= al.maxSize {
		al.entries = al.entries[1:]
	}
	al.entries = append(al.entries, entry)

	if al.output != nil {
		al.writeEntry(entry)
	}
}

func (al *AuditLogger) writeEntry(e AuditEntry) {
	var b strings.Builder
	b.WriteString("AUDIT ")
	b.WriteString(e.Timestamp.Format("2006-01-02T15:04:05.000Z07:00"))
	b.WriteString(" action=")
	b.WriteString(string(e.Action))
	b.WriteString(" actor=")
	b.WriteString(e.Actor)
	b.WriteString(" resource=")
	b.WriteString(e.Resource)

	for k, v := range e.Details {
		b.WriteString(" ")
		b.WriteString(k)
		b.WriteString("=")
		b.WriteString(v)
	}
	b.WriteString("\n")

	fmt.Fprint(al.output, b.String())
}

// Entries returns a copy of all audit entries.
func (al *AuditLogger) Entries() []AuditEntry {
	al.mu.Lock()
	defer al.mu.Unlock()

	result := make([]AuditEntry, len(al.entries))
	copy(result, al.entries)
	return result
}

// Count returns the number of audit entries.
func (al *AuditLogger) Count() int {
	al.mu.Lock()
	defer al.mu.Unlock()
	return len(al.entries)
}

// FindByAction returns entries matching a specific action.
func (al *AuditLogger) FindByAction(action AuditAction) []AuditEntry {
	al.mu.Lock()
	defer al.mu.Unlock()

	var result []AuditEntry
	for _, e := range al.entries {
		if e.Action == action {
			result = append(result, e)
		}
	}
	return result
}

// FindByActor returns entries for a specific actor.
func (al *AuditLogger) FindByActor(actor string) []AuditEntry {
	al.mu.Lock()
	defer al.mu.Unlock()

	var result []AuditEntry
	for _, e := range al.entries {
		if e.Actor == actor {
			result = append(result, e)
		}
	}
	return result
}

// Clear removes all audit entries.
func (al *AuditLogger) Clear() {
	al.mu.Lock()
	defer al.mu.Unlock()
	al.entries = al.entries[:0]
}