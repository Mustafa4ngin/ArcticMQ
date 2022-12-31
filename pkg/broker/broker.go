package broker

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/config"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

var (
	ErrBrokerClosed  = errors.New("broker is closed")
	ErrMaxTopics     = errors.New("maximum number of topics reached")
	ErrInvalidTopic  = errors.New("invalid topic name")
)

type Broker struct {
	mu      sync.RWMutex
	topics  map[string]*Topic
	router  *Router
	config  *config.BrokerConfig
	closed  bool
	stats   BrokerStats
}

type BrokerStats struct {
	TopicCount       int
	TotalMessages    uint64
	TotalBytes       uint64
	TotalSubscribers int64
	StartedAt        time.Time
}

func New(cfg *config.BrokerConfig) *Broker {
	return &Broker{
		topics: make(map[string]*Topic),
		router: NewRouter(),
		config: cfg,
		stats:  BrokerStats{StartedAt: time.Now()},
	}
}

func (b *Broker) CreateTopic(name string, partitions int) (*Topic, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return nil, ErrBrokerClosed
	}

	if name == "" {
		return nil, ErrInvalidTopic
	}

	if _, exists := b.topics[name]; exists {
		return nil, ErrTopicExists
	}

	if len(b.topics) >= b.config.MaxTopics {
		return nil, ErrMaxTopics
	}

	if partitions <= 0 {
		partitions = b.config.DefaultPartitions
	}
	if partitions > b.config.MaxPartitions {
		partitions = b.config.MaxPartitions
	}

	topic := NewTopic(name, partitions, 100000)
	b.topics[name] = topic
	b.stats.TopicCount = len(b.topics)

	return topic, nil
}

func (b *Broker) DeleteTopic(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return ErrBrokerClosed
	}

	if _, exists := b.topics[name]; !exists {
		return ErrTopicNotFound
	}

	delete(b.topics, name)
	b.stats.TopicCount = len(b.topics)
	return nil
}

func (b *Broker) GetTopic(name string) (*Topic, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.closed {
		return nil, ErrBrokerClosed
	}

	topic, ok := b.topics[name]
	if !ok {
		return nil, ErrTopicNotFound
	}
	return topic, nil
}

func (b *Broker) ListTopics() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()

	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		names = append(names, name)
	}
	return names
}

func (b *Broker) Publish(topicName string, msg *message.Message) error {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrBrokerClosed
	}

	topic, ok := b.topics[topicName]
	b.mu.RUnlock()

	if !ok {
		return ErrTopicNotFound
	}

	if err := topic.Publish(msg); err != nil {
		return err
	}

	matches := b.router.Match(topicName)
	for _, m := range matches {
		if m.Callback != nil {
			m.Callback(topicName)
		}
	}

	atomic.AddUint64(&b.stats.TotalMessages, 1)
	atomic.AddUint64(&b.stats.TotalBytes, uint64(msg.Size()))

	return nil
}

func (b *Broker) Subscribe(topicName string, sub *Subscriber) error {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrBrokerClosed
	}

	topic, ok := b.topics[topicName]
	b.mu.RUnlock()

	if !ok {
		return ErrTopicNotFound
	}

	topic.Subscribe(sub)

	atomic.AddInt64(&b.stats.TotalSubscribers, 1)

	return nil
}

func (b *Broker) Unsubscribe(topicName, subscriberID string) error {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrBrokerClosed
	}

	topic, ok := b.topics[topicName]
	b.mu.RUnlock()

	if !ok {
		return ErrTopicNotFound
	}

	if topic.Unsubscribe(subscriberID) {
		atomic.AddInt64(&b.stats.TotalSubscribers, -1)
	}

	return nil
}

func (b *Broker) AddRoute(subscriberID, pattern string, cb func(string)) {
	b.router.AddRoute(subscriberID, pattern, cb)
}

func (b *Broker) RemoveRoute(subscriberID, pattern string) {
	b.router.RemoveRoute(subscriberID, pattern)
}

func (b *Broker) Stats() BrokerStats {
	b.mu.RLock()
	tc := b.stats.TopicCount
	sa := b.stats.StartedAt
	b.mu.RUnlock()

	return BrokerStats{
		TopicCount:       tc,
		TotalMessages:    atomic.LoadUint64(&b.stats.TotalMessages),
		TotalBytes:       atomic.LoadUint64(&b.stats.TotalBytes),
		TotalSubscribers: atomic.LoadInt64(&b.stats.TotalSubscribers),
		StartedAt:        sa,
	}
}

func (b *Broker) TopicStats(name string) (TopicStats, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	topic, ok := b.topics[name]
	if !ok {
		return TopicStats{}, ErrTopicNotFound
	}
	return topic.Stats(), nil
}

func (b *Broker) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
}