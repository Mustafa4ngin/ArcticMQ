package broker

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/queue"
)

var (
	ErrTopicExists   = errors.New("topic already exists")
	ErrTopicNotFound = errors.New("topic not found")
	ErrTopicFull     = errors.New("topic queue is full")
)

type Partition struct {
	ID    int
	Queue *queue.FIFOQueue
	mu    sync.Mutex
}

const fanOutWorkers = 64

type Topic struct {
	mu           sync.RWMutex
	Name         string
	Partitions   []*Partition
	CreatedAt    time.Time
	messageCount uint64
	byteCount    uint64
	Subscribers  map[string]*Subscriber
	Retained     *message.Message
	MaxQueueSize int
	fanOutCh     chan fanOutItem
}

type Subscriber struct {
	ID       string
	TopicName string
	GroupID  string
	Callback func(*message.Message)
	Active   bool
	JoinedAt time.Time
}

type fanOutItem struct {
	callback func(*message.Message)
	msg      *message.Message
}

func NewTopic(name string, numPartitions, maxQueueSize int) *Topic {
	partitions := make([]*Partition, numPartitions)
	for i := 0; i < numPartitions; i++ {
		partitions[i] = &Partition{
			ID:    i,
			Queue: queue.NewFIFO(1024),
		}
	}

	t := &Topic{
		Name:         name,
		Partitions:   partitions,
		CreatedAt:    time.Now(),
		Subscribers:  make(map[string]*Subscriber),
		MaxQueueSize: maxQueueSize,
		fanOutCh:     make(chan fanOutItem, 4096),
	}

	for i := 0; i < fanOutWorkers; i++ {
		go t.fanOutWorker()
	}

	return t
}

func (t *Topic) Publish(msg *message.Message) error {
	t.mu.RLock()
	partIdx := t.selectPartition(msg)
	p := t.Partitions[partIdx]

	p.mu.Lock()
	if p.Queue.Len() >= t.MaxQueueSize {
		p.mu.Unlock()
		t.mu.RUnlock()
		return ErrTopicFull
	}
	msg.Partition = partIdx
	p.Queue.Enqueue(msg)
	p.mu.Unlock()

	subs := t.collectActiveSubs()
	t.mu.RUnlock()

	atomic.AddUint64(&t.messageCount, 1)
	atomic.AddUint64(&t.byteCount, uint64(msg.Size()))

	t.fanOut(msg, subs)
	return nil
}

func (t *Topic) Subscribe(sub *Subscriber) {
	t.mu.Lock()
	defer t.mu.Unlock()

	sub.Active = true
	sub.JoinedAt = time.Now()
	sub.TopicName = t.Name
	t.Subscribers[sub.ID] = sub
}

func (t *Topic) Unsubscribe(subID string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	sub, ok := t.Subscribers[subID]
	if !ok {
		return false
	}
	sub.Active = false
	delete(t.Subscribers, subID)
	return true
}

func (t *Topic) Poll(partition, maxMessages int) []*message.Message {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if partition < 0 || partition >= len(t.Partitions) {
		return nil
	}

	p := t.Partitions[partition]
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.Queue.Drain(maxMessages)
}

func (t *Topic) SubscriberCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.Subscribers)
}

func (t *Topic) PartitionCount() int {
	return len(t.Partitions)
}

func (t *Topic) QueueDepth() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.queueDepthLocked()
}

func (t *Topic) queueDepthLocked() int {
	total := 0
	for _, p := range t.Partitions {
		p.mu.Lock()
		total += p.Queue.Len()
		p.mu.Unlock()
	}
	return total
}

func (t *Topic) SetRetained(msg *message.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Retained = msg.Clone()
}

func (t *Topic) GetRetained() *message.Message {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.Retained == nil {
		return nil
	}
	return t.Retained.Clone()
}

func (t *Topic) Stats() TopicStats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return TopicStats{
		Name:         t.Name,
		Partitions:   len(t.Partitions),
		Subscribers:  len(t.Subscribers),
		MessageCount: atomic.LoadUint64(&t.messageCount),
		ByteCount:    atomic.LoadUint64(&t.byteCount),
		QueueDepth:   t.queueDepthLocked(),
		CreatedAt:    t.CreatedAt,
	}
}

type TopicStats struct {
	Name         string
	Partitions   int
	Subscribers  int
	MessageCount uint64
	ByteCount    uint64
	QueueDepth   int
	CreatedAt    time.Time
}

func (t *Topic) selectPartition(msg *message.Message) int {
	if msg.Partition >= 0 && msg.Partition < len(t.Partitions) {
		return msg.Partition
	}
	h := fnv1a(msg.ID)
	return int(h % uint32(len(t.Partitions)))
}

func (t *Topic) collectActiveSubs() []Subscriber {
	subs := make([]Subscriber, 0, len(t.Subscribers))
	for _, sub := range t.Subscribers {
		if sub.Active && sub.Callback != nil {
			subs = append(subs, *sub)
		}
	}
	return subs
}

func (t *Topic) fanOut(msg *message.Message, subs []Subscriber) {
	for i := range subs {
		clone := msg.Clone()
		select {
		case t.fanOutCh <- fanOutItem{callback: subs[i].Callback, msg: clone}:
		default:
			go subs[i].Callback(clone)
		}
	}
}

func (t *Topic) fanOutWorker() {
	for item := range t.fanOutCh {
		item.callback(item.msg)
	}
}

func fnv1a(s string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}