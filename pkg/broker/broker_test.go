package broker

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/config"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

func defaultBrokerConfig() *config.BrokerConfig {
	return &config.BrokerConfig{
		MaxTopics:         100,
		MaxPartitions:     16,
		DefaultPartitions: 4,
		MaxSubscribers:    1000,
		MessageTTL:        time.Hour,
		CleanupInterval:   time.Minute,
	}
}

func TestBrokerCreateTopic(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	topic, err := b.CreateTopic("orders", 4)
	if err != nil {
		t.Fatal(err)
	}
	if topic.Name != "orders" {
		t.Fatalf("expected 'orders', got %s", topic.Name)
	}
	if topic.PartitionCount() != 4 {
		t.Fatalf("expected 4 partitions, got %d", topic.PartitionCount())
	}
}

func TestBrokerCreateTopicDuplicate(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("orders", 4)
	_, err := b.CreateTopic("orders", 4)
	if err != ErrTopicExists {
		t.Fatalf("expected ErrTopicExists, got %v", err)
	}
}

func TestBrokerCreateTopicInvalidName(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	_, err := b.CreateTopic("", 4)
	if err != ErrInvalidTopic {
		t.Fatalf("expected ErrInvalidTopic, got %v", err)
	}
}

func TestBrokerMaxTopics(t *testing.T) {
	cfg := defaultBrokerConfig()
	cfg.MaxTopics = 2
	b := New(cfg)
	defer b.Close()

	b.CreateTopic("t1", 1)
	b.CreateTopic("t2", 1)
	_, err := b.CreateTopic("t3", 1)
	if err != ErrMaxTopics {
		t.Fatalf("expected ErrMaxTopics, got %v", err)
	}
}

func TestBrokerDeleteTopic(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("temp", 2)
	if err := b.DeleteTopic("temp"); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteTopic("temp"); err != ErrTopicNotFound {
		t.Fatalf("expected ErrTopicNotFound, got %v", err)
	}
}

func TestBrokerListTopics(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("a", 1)
	b.CreateTopic("b", 1)
	b.CreateTopic("c", 1)

	topics := b.ListTopics()
	if len(topics) != 3 {
		t.Fatalf("expected 3, got %d", len(topics))
	}
}

func TestBrokerPublish(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("events", 4)
	msg := message.New("events", []byte("test event"))

	if err := b.Publish("events", msg); err != nil {
		t.Fatal(err)
	}

	stats := b.Stats()
	if stats.TotalMessages != 1 {
		t.Fatalf("expected 1 message, got %d", stats.TotalMessages)
	}
}

func TestBrokerPublishNoTopic(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	err := b.Publish("nonexistent", message.New("x", []byte("data")))
	if err != ErrTopicNotFound {
		t.Fatalf("expected ErrTopicNotFound, got %v", err)
	}
}

func TestBrokerSubscribe(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("events", 4)

	var received int32
	sub := &Subscriber{
		ID: "sub-1",
		Callback: func(m *message.Message) {
			atomic.AddInt32(&received, 1)
		},
	}

	if err := b.Subscribe("events", sub); err != nil {
		t.Fatal(err)
	}

	b.Publish("events", message.New("events", []byte("msg1")))
	b.Publish("events", message.New("events", []byte("msg2")))

	time.Sleep(50 * time.Millisecond)

	if atomic.LoadInt32(&received) != 2 {
		t.Fatalf("expected 2, got %d", received)
	}
}

func TestBrokerUnsubscribe(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("events", 4)

	sub := &Subscriber{ID: "sub-1"}
	b.Subscribe("events", sub)

	stats, _ := b.TopicStats("events")
	if stats.Subscribers != 1 {
		t.Fatalf("expected 1, got %d", stats.Subscribers)
	}

	b.Unsubscribe("events", "sub-1")
	stats, _ = b.TopicStats("events")
	if stats.Subscribers != 0 {
		t.Fatalf("expected 0, got %d", stats.Subscribers)
	}
}

func TestBrokerClosed(t *testing.T) {
	b := New(defaultBrokerConfig())
	b.Close()

	_, err := b.CreateTopic("x", 1)
	if err != ErrBrokerClosed {
		t.Fatalf("expected ErrBrokerClosed, got %v", err)
	}
}

func TestTopicPublishPoll(t *testing.T) {
	topic := NewTopic("test", 2, 10000)

	for i := 0; i < 20; i++ {
		topic.Publish(message.New("test", []byte{byte(i)}))
	}

	if topic.QueueDepth() != 20 {
		t.Fatalf("expected 20, got %d", topic.QueueDepth())
	}

	msgs := topic.Poll(0, 100)
	msgs = append(msgs, topic.Poll(1, 100)...)
	if len(msgs) != 20 {
		t.Fatalf("expected 20 polled, got %d", len(msgs))
	}
}

func TestTopicRetained(t *testing.T) {
	topic := NewTopic("test", 1, 10000)

	topic.SetRetained(message.New("test", []byte("retained")))
	got := topic.GetRetained()
	if got == nil || string(got.Payload) != "retained" {
		t.Fatal("retained message mismatch")
	}
}

func TestRouterExactMatch(t *testing.T) {
	r := NewRouter()
	r.AddRoute("s1", "orders.created", nil)

	matches := r.Match("orders.created")
	if len(matches) != 1 {
		t.Fatalf("expected 1 match, got %d", len(matches))
	}

	matches = r.Match("orders.deleted")
	if len(matches) != 0 {
		t.Fatalf("expected 0 matches, got %d", len(matches))
	}
}

func TestRouterWildcard(t *testing.T) {
	r := NewRouter()
	r.AddRoute("s1", "orders.*", nil)

	if len(r.Match("orders.created")) != 1 {
		t.Fatal("expected match for orders.created")
	}
	if len(r.Match("orders.deleted")) != 1 {
		t.Fatal("expected match for orders.deleted")
	}
	if len(r.Match("users.created")) != 0 {
		t.Fatal("should not match users.created")
	}
}

func TestRouterMultiLevelWildcard(t *testing.T) {
	r := NewRouter()
	r.AddRoute("s1", "events.>", nil)

	if len(r.Match("events.user.created")) != 1 {
		t.Fatal("expected match for multi-level")
	}
	if len(r.Match("events.user")) != 1 {
		t.Fatal("expected match for single-level under >")
	}
	if len(r.Match("other.user")) != 0 {
		t.Fatal("should not match other.user")
	}
}

func TestRouterRemoveRoute(t *testing.T) {
	r := NewRouter()
	r.AddRoute("s1", "orders.created", nil)

	if !r.RemoveRoute("s1", "orders.created") {
		t.Fatal("remove should return true")
	}
	if r.RemoveRoute("s1", "orders.created") {
		t.Fatal("second remove should return false")
	}
}

func TestRouterRouteCount(t *testing.T) {
	r := NewRouter()
	r.AddRoute("s1", "a.b", nil)
	r.AddRoute("s2", "c.*", nil)
	r.AddRoute("s3", "d.>", nil)

	if r.RouteCount() != 3 {
		t.Fatalf("expected 3, got %d", r.RouteCount())
	}
}

func TestBrokerConcurrentPublish(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("concurrent", 8)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				b.Publish("concurrent", message.New("concurrent", []byte{byte(n), byte(j)}))
			}
		}(i)
	}
	wg.Wait()

	stats := b.Stats()
	if stats.TotalMessages != 1000 {
		t.Fatalf("expected 1000, got %d", stats.TotalMessages)
	}
}

func TestTopicDefaultPartitions(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	topic, _ := b.CreateTopic("default-parts", 0)
	if topic.PartitionCount() != 4 {
		t.Fatalf("expected default 4 partitions, got %d", topic.PartitionCount())
	}
}

func TestFNV1a(t *testing.T) {
	h1 := fnv1a("hello")
	h2 := fnv1a("world")
	if h1 == h2 {
		t.Fatal("different strings should produce different hashes")
	}
	if fnv1a("hello") != fnv1a("hello") {
		t.Fatal("same string should produce same hash")
	}
}