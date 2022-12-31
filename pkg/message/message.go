package message

import (
	"encoding/binary"
	"encoding/hex"
	"sync/atomic"
	"time"
)

type Priority uint8

const (
	PriorityLow    Priority = 0
	PriorityNormal Priority = 1
	PriorityHigh   Priority = 2
	PriorityCritical Priority = 3
)

type Status uint8

const (
	StatusPending   Status = 0
	StatusDelivered Status = 1
	StatusAcked     Status = 2
	StatusNacked    Status = 3
	StatusExpired   Status = 4
	StatusDead      Status = 5
)

type Message struct {
	ID          string
	Topic       string
	Partition   int
	Payload     []byte
	Headers     map[string]string
	Priority    Priority
	CreatedAt   time.Time
	DeliverAt   time.Time
	ExpiresAt   time.Time
	Attempts    int
	MaxAttempts int
	Status      Status
	ProducerID  string
	Sequence    uint64
}

func New(topic string, payload []byte) *Message {
	now := time.Now()
	return &Message{
		ID:          generateID(),
		Topic:       topic,
		Payload:     payload,
		Headers:     make(map[string]string),
		Priority:    PriorityNormal,
		CreatedAt:   now,
		DeliverAt:   now,
		ExpiresAt:   now.Add(24 * time.Hour),
		MaxAttempts: 3,
		Status:      StatusPending,
	}
}

func NewWithPriority(topic string, payload []byte, prio Priority) *Message {
	m := New(topic, payload)
	m.Priority = prio
	return m
}

func NewDelayed(topic string, payload []byte, delay time.Duration) *Message {
	m := New(topic, payload)
	m.DeliverAt = m.CreatedAt.Add(delay)
	return m
}

func (m *Message) SetHeader(key, value string) {
	m.Headers[key] = value
}

func (m *Message) GetHeader(key string) (string, bool) {
	v, ok := m.Headers[key]
	return v, ok
}

func (m *Message) IsExpired() bool {
	return time.Now().After(m.ExpiresAt)
}

func (m *Message) IsReady() bool {
	return time.Now().After(m.DeliverAt) || time.Now().Equal(m.DeliverAt)
}

func (m *Message) CanRetry() bool {
	return m.Attempts < m.MaxAttempts
}

func (m *Message) Size() int {
	size := len(m.ID) + len(m.Topic) + len(m.Payload) + len(m.ProducerID)
	for k, v := range m.Headers {
		size += len(k) + len(v)
	}
	return size
}

func (m *Message) Clone() *Message {
	headers := make(map[string]string, len(m.Headers))
	for k, v := range m.Headers {
		headers[k] = v
	}
	payload := make([]byte, len(m.Payload))
	copy(payload, m.Payload)

	return &Message{
		ID:          m.ID,
		Topic:       m.Topic,
		Partition:   m.Partition,
		Payload:     payload,
		Headers:     headers,
		Priority:    m.Priority,
		CreatedAt:   m.CreatedAt,
		DeliverAt:   m.DeliverAt,
		ExpiresAt:   m.ExpiresAt,
		Attempts:    m.Attempts,
		MaxAttempts: m.MaxAttempts,
		Status:      m.Status,
		ProducerID:  m.ProducerID,
		Sequence:    m.Sequence,
	}
}

var idCounter uint64

func GenerateID() string {
	return generateID()
}

func generateID() string {
	ts := uint64(time.Now().UnixNano())
	seq := atomic.AddUint64(&idCounter, 1)
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], ts)
	binary.BigEndian.PutUint64(b[8:], seq)
	return hex.EncodeToString(b[:])
}

type Batch struct {
	Messages []*Message
	Topic    string
}

func NewBatch(topic string, msgs ...*Message) *Batch {
	return &Batch{
		Messages: msgs,
		Topic:    topic,
	}
}

func (b *Batch) Add(msg *Message) {
	b.Messages = append(b.Messages, msg)
}

func (b *Batch) Len() int {
	return len(b.Messages)
}

func (b *Batch) TotalSize() int {
	total := 0
	for _, m := range b.Messages {
		total += m.Size()
	}
	return total
}