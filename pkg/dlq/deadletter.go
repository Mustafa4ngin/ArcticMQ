package dlq

import (
	"errors"
	"sync"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

var (
	ErrDLQFull     = errors.New("dead-letter queue is full")
	ErrDLQDisabled = errors.New("dead-letter queue is disabled")
)

type DeadLetterQueue struct {
	mu         sync.RWMutex
	messages   []*DeadMessage
	index      map[string]int
	maxSize    int
	enabled    bool
	stats      DLQStats
}

type DeadMessage struct {
	Original     *message.Message
	Reason       string
	FailedAt     time.Time
	Attempts     int
	LastError    string
	SourceTopic  string
	RetryPolicy  *RetryPolicy
}

type DLQStats struct {
	TotalReceived  uint64
	TotalRetried   uint64
	TotalDiscarded uint64
	CurrentSize    int
}

func New(maxSize int, enabled bool) *DeadLetterQueue {
	return &DeadLetterQueue{
		messages: make([]*DeadMessage, 0, 64),
		index:    make(map[string]int, 64),
		maxSize:  maxSize,
		enabled:  enabled,
	}
}

func (dlq *DeadLetterQueue) Add(msg *message.Message, reason, lastError string) error {
	dlq.mu.Lock()
	defer dlq.mu.Unlock()

	if !dlq.enabled {
		return ErrDLQDisabled
	}

	if len(dlq.messages) >= dlq.maxSize {
		return ErrDLQFull
	}

	dm := &DeadMessage{
		Original:    msg.Clone(),
		Reason:      reason,
		FailedAt:    time.Now(),
		Attempts:    msg.Attempts,
		LastError:   lastError,
		SourceTopic: msg.Topic,
	}

	msg.Status = message.StatusDead
	dlq.index[msg.ID] = len(dlq.messages)
	dlq.messages = append(dlq.messages, dm)
	dlq.stats.TotalReceived++
	dlq.stats.CurrentSize = len(dlq.messages)

	return nil
}

func (dlq *DeadLetterQueue) Peek(limit int) []*DeadMessage {
	dlq.mu.RLock()
	defer dlq.mu.RUnlock()

	if limit <= 0 || limit > len(dlq.messages) {
		limit = len(dlq.messages)
	}

	result := make([]*DeadMessage, limit)
	copy(result, dlq.messages[:limit])
	return result
}

func (dlq *DeadLetterQueue) removeAt(i int) {
	last := len(dlq.messages) - 1
	if i != last {
		dlq.messages[i] = dlq.messages[last]
		dlq.index[dlq.messages[i].Original.ID] = i
	}
	dlq.messages[last] = nil
	dlq.messages = dlq.messages[:last]
}

func (dlq *DeadLetterQueue) Remove(msgID string) bool {
	dlq.mu.Lock()
	defer dlq.mu.Unlock()

	i, ok := dlq.index[msgID]
	if !ok {
		return false
	}
	delete(dlq.index, msgID)
	dlq.removeAt(i)
	dlq.stats.CurrentSize = len(dlq.messages)
	return true
}

func (dlq *DeadLetterQueue) RetryOne(msgID string) (*message.Message, bool) {
	dlq.mu.Lock()
	defer dlq.mu.Unlock()

	i, ok := dlq.index[msgID]
	if !ok {
		return nil, false
	}

	dm := dlq.messages[i]
	msg := dm.Original.Clone()
	msg.Status = message.StatusPending
	msg.Attempts++

	delete(dlq.index, msgID)
	dlq.removeAt(i)
	dlq.stats.TotalRetried++
	dlq.stats.CurrentSize = len(dlq.messages)
	return msg, true
}

func (dlq *DeadLetterQueue) RetryAll() []*message.Message {
	dlq.mu.Lock()
	defer dlq.mu.Unlock()

	var retried []*message.Message
	for _, dm := range dlq.messages {
		msg := dm.Original.Clone()
		msg.Status = message.StatusPending
		msg.Attempts++
		retried = append(retried, msg)
		dlq.stats.TotalRetried++
	}

	dlq.messages = dlq.messages[:0]
	dlq.index = make(map[string]int, 64)
	dlq.stats.CurrentSize = 0
	return retried
}

func (dlq *DeadLetterQueue) Purge() int {
	dlq.mu.Lock()
	defer dlq.mu.Unlock()

	count := len(dlq.messages)
	dlq.stats.TotalDiscarded += uint64(count)
	dlq.messages = dlq.messages[:0]
	dlq.index = make(map[string]int, 64)
	dlq.stats.CurrentSize = 0
	return count
}

func (dlq *DeadLetterQueue) PurgeOlderThan(age time.Duration) int {
	dlq.mu.Lock()
	defer dlq.mu.Unlock()

	cutoff := time.Now().Add(-age)
	var kept []*DeadMessage
	purged := 0

	for _, dm := range dlq.messages {
		if dm.FailedAt.Before(cutoff) {
			purged++
			dlq.stats.TotalDiscarded++
		} else {
			kept = append(kept, dm)
		}
	}

	dlq.messages = kept
	dlq.rebuildIndex()
	dlq.stats.CurrentSize = len(dlq.messages)
	return purged
}

func (dlq *DeadLetterQueue) rebuildIndex() {
	dlq.index = make(map[string]int, len(dlq.messages))
	for i, dm := range dlq.messages {
		dlq.index[dm.Original.ID] = i
	}
}

func (dlq *DeadLetterQueue) Len() int {
	dlq.mu.RLock()
	defer dlq.mu.RUnlock()
	return len(dlq.messages)
}

func (dlq *DeadLetterQueue) Stats() DLQStats {
	dlq.mu.RLock()
	defer dlq.mu.RUnlock()
	return dlq.stats
}

func (dlq *DeadLetterQueue) FindByTopic(topic string) []*DeadMessage {
	dlq.mu.RLock()
	defer dlq.mu.RUnlock()

	var result []*DeadMessage
	for _, dm := range dlq.messages {
		if dm.SourceTopic == topic {
			result = append(result, dm)
		}
	}
	return result
}

func (dlq *DeadLetterQueue) CountByReason() map[string]int {
	dlq.mu.RLock()
	defer dlq.mu.RUnlock()

	counts := make(map[string]int)
	for _, dm := range dlq.messages {
		counts[dm.Reason]++
	}
	return counts
}