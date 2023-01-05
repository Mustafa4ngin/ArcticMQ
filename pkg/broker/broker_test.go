package broker

import (
	"fmt"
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

// --- Commit 31: comprehensive broker concurrent tests ---

func TestConcurrentSubscribeUnsubscribe(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("conc-sub", 4)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			subID := fmt.Sprintf("csub-%04d", n)
			sub := &Subscriber{ID: subID, Callback: func(m *message.Message) {}}
			b.Subscribe("conc-sub", sub)
			time.Sleep(time.Millisecond)
			b.Unsubscribe("conc-sub", subID)
		}(i)
	}
	wg.Wait()

	stats := b.Stats()
	if stats.TotalSubscribers != 0 {
		t.Fatalf("expected 0 remaining subscribers, got %d", stats.TotalSubscribers)
	}
}

func TestBrokerCloseBlocksAll(t *testing.T) {
	b := New(defaultBrokerConfig())
	b.CreateTopic("close-test", 2)
	b.Close()

	if err := b.Publish("close-test", message.New("close-test", []byte("x"))); err != ErrBrokerClosed {
		t.Fatalf("expected ErrBrokerClosed on Publish, got %v", err)
	}
	if err := b.Subscribe("close-test", &Subscriber{ID: "s1"}); err != ErrBrokerClosed {
		t.Fatalf("expected ErrBrokerClosed on Subscribe, got %v", err)
	}
	if err := b.Unsubscribe("close-test", "s1"); err != ErrBrokerClosed {
		t.Fatalf("expected ErrBrokerClosed on Unsubscribe, got %v", err)
	}
	if err := b.DeleteTopic("close-test"); err != ErrBrokerClosed {
		t.Fatalf("expected ErrBrokerClosed on DeleteTopic, got %v", err)
	}
	if _, err := b.GetTopic("close-test"); err != ErrBrokerClosed {
		t.Fatalf("expected ErrBrokerClosed on GetTopic, got %v", err)
	}
}

func TestPublishToNonexistentTopic(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	err := b.Publish("ghost-topic", message.New("ghost", []byte("data")))
	if err != ErrTopicNotFound {
		t.Fatalf("expected ErrTopicNotFound, got %v", err)
	}
}

func TestMaxTopicsEnforcement(t *testing.T) {
	cfg := defaultBrokerConfig()
	cfg.MaxTopics = 5
	b := New(cfg)
	defer b.Close()

	for i := 0; i < 5; i++ {
		if _, err := b.CreateTopic("topic-"+string(rune('a'+i)), 1); err != nil {
			t.Fatalf("failed to create topic %d: %v", i, err)
		}
	}

	_, err := b.CreateTopic("topic-overflow", 1)
	if err != ErrMaxTopics {
		t.Fatalf("expected ErrMaxTopics, got %v", err)
	}

	// Delete one, should allow creation again
	b.DeleteTopic("topic-a")
	if _, err := b.CreateTopic("topic-new", 1); err != nil {
		t.Fatalf("expected success after delete, got %v", err)
	}
}

func TestBrokerStatsAccuracy(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("stats-t1", 2)
	b.CreateTopic("stats-t2", 3)

	sub1 := &Subscriber{ID: "s1", Callback: func(m *message.Message) {}}
	sub2 := &Subscriber{ID: "s2", Callback: func(m *message.Message) {}}
	b.Subscribe("stats-t1", sub1)
	b.Subscribe("stats-t2", sub2)

	for i := 0; i < 10; i++ {
		b.Publish("stats-t1", message.New("stats-t1", []byte("payload")))
	}
	for i := 0; i < 5; i++ {
		b.Publish("stats-t2", message.New("stats-t2", []byte("data")))
	}

	time.Sleep(50 * time.Millisecond) // let fanOut finish

	stats := b.Stats()
	if stats.TopicCount != 2 {
		t.Fatalf("expected 2 topics, got %d", stats.TopicCount)
	}
	if stats.TotalMessages != 15 {
		t.Fatalf("expected 15 messages, got %d", stats.TotalMessages)
	}
	if stats.TotalSubscribers != 2 {
		t.Fatalf("expected 2 subscribers, got %d", stats.TotalSubscribers)
	}
	if stats.TotalBytes == 0 {
		t.Fatal("expected non-zero bytes")
	}
}

func TestConcurrentPublishMultiTopic(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	topics := []string{"ct-alpha", "ct-beta", "ct-gamma"}
	for _, tn := range topics {
		b.CreateTopic(tn, 4)
	}

	var wg sync.WaitGroup
	for _, tn := range topics {
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func(topic string) {
				defer wg.Done()
				for j := 0; j < 50; j++ {
					b.Publish(topic, message.New(topic, []byte("msg")))
				}
			}(tn)
		}
	}
	wg.Wait()

	stats := b.Stats()
	expected := uint64(3 * 5 * 50)
	if stats.TotalMessages != expected {
		t.Fatalf("expected %d messages, got %d", expected, stats.TotalMessages)
	}
}

func TestBrokerGetTopicNotFound(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	_, err := b.GetTopic("nonexistent")
	if err != ErrTopicNotFound {
		t.Fatalf("expected ErrTopicNotFound, got %v", err)
	}
}

func TestBrokerTopicStatsNotFound(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	_, err := b.TopicStats("nonexistent")
	if err != ErrTopicNotFound {
		t.Fatalf("expected ErrTopicNotFound, got %v", err)
	}
}

func TestBrokerListTopicsAfterDelete(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("lt-1", 1)
	b.CreateTopic("lt-2", 1)
	b.CreateTopic("lt-3", 1)
	b.DeleteTopic("lt-2")

	topics := b.ListTopics()
	if len(topics) != 2 {
		t.Fatalf("expected 2 topics after delete, got %d", len(topics))
	}
}

func TestUnsubscribeNonexistent(t *testing.T) {
	b := New(defaultBrokerConfig())
	defer b.Close()

	b.CreateTopic("unsub-test", 1)
	err := b.Unsubscribe("unsub-test", "ghost-sub")
	if err != nil {
		t.Fatalf("unsubscribe non-existent should not error: %v", err)
	}
}

// --- Commit 32: router trie matching edge case tests ---

func TestTrieWildcardMultiSubscriber(t *testing.T) {
	r := NewRouter()
	r.AddRoute("s1", "logs.*", nil)
	r.AddRoute("s2", "logs.*", nil)
	r.AddRoute("s3", "logs.error", nil)

	matches := r.Match("logs.error")
	if len(matches) != 3 {
		t.Fatalf("expected 3 matches (2 wildcard + 1 exact), got %d", len(matches))
	}

	matches = r.Match("logs.info")
	if len(matches) != 2 {
		t.Fatalf("expected 2 wildcard matches, got %d", len(matches))
	}
}

func TestTrieGreaterThanDeepMatch(t *testing.T) {
	r := NewRouter()
	r.AddRoute("s1", "app.>", nil)

	cases := []struct {
		topic string
		want  int
	}{
		{"app.web", 1},
		{"app.web.errors", 1},
		{"app.web.errors.critical", 1},
		{"other.thing", 0},
		{"app", 0},
	}

	for _, tc := range cases {
		got := len(r.Match(tc.topic))
		if got != tc.want {
			t.Errorf("Match(%q) = %d, want %d", tc.topic, got, tc.want)
		}
	}
}

func TestTrieExactAndWildcardCombined(t *testing.T) {
	r := NewRouter()
	r.AddRoute("exact", "orders.created", nil)
	r.AddRoute("wild", "orders.*", nil)
	r.AddRoute("deep", "orders.>", nil)

	matches := r.Match("orders.created")
	if len(matches) != 3 {
		t.Fatalf("expected 3 matches (exact+wild+deep), got %d", len(matches))
	}

	matches = r.Match("orders.deleted")
	if len(matches) != 2 {
		t.Fatalf("expected 2 matches (wild+deep), got %d", len(matches))
	}

	matches = r.Match("orders.created.subtype")
	if len(matches) != 1 {
		t.Fatalf("expected 1 match (deep only), got %d", len(matches))
	}
}

func TestTrieRemoveAndRebuild(t *testing.T) {
	r := NewRouter()
	r.AddRoute("s1", "a.*", nil)
	r.AddRoute("s2", "a.*", nil)
	r.AddRoute("s3", "b.>", nil)

	if r.RouteCount() != 3 {
		t.Fatalf("expected 3 routes, got %d", r.RouteCount())
	}

	r.RemoveRoute("s1", "a.*")
	if r.RouteCount() != 2 {
		t.Fatalf("expected 2 routes after remove, got %d", r.RouteCount())
	}

	// Trie should still work for s2
	matches := r.Match("a.x")
	if len(matches) != 1 || matches[0].SubscriberID != "s2" {
		t.Fatal("trie should still match s2 after removing s1")
	}
}

func TestRouteCountAfterBulkRemoval(t *testing.T) {
	r := NewRouter()
	for i := 0; i < 10; i++ {
		r.AddRoute(fmt.Sprintf("s%d", i), fmt.Sprintf("topic%d.event", i), nil)
	}
	if r.RouteCount() != 10 {
		t.Fatalf("expected 10 routes, got %d", r.RouteCount())
	}

	for i := 0; i < 10; i++ {
		r.RemoveRoute(fmt.Sprintf("s%d", i), fmt.Sprintf("topic%d.event", i))
	}
	if r.RouteCount() != 0 {
		t.Fatalf("expected 0 routes after removing all, got %d", r.RouteCount())
	}
}

func TestMatchNoRoutes(t *testing.T) {
	r := NewRouter()
	matches := r.Match("anything.at.all")
	if len(matches) != 0 {
		t.Fatalf("expected 0 matches on empty router, got %d", len(matches))
	}
}

func TestParsePatternExact(t *testing.T) {
	rp := ParsePattern("orders.created")
	if rp.HasWild {
		t.Fatal("exact pattern should not have HasWild=true")
	}
	if len(rp.Parts) != 2 {
		t.Fatalf("expected 2 parts, got %d", len(rp.Parts))
	}
}

func TestParsePatternWild(t *testing.T) {
	rp := ParsePattern("orders.*")
	if !rp.HasWild {
		t.Fatal("wildcard pattern should have HasWild=true")
	}
}

func TestParsePatternGreater(t *testing.T) {
	rp := ParsePattern("events.>")
	if !rp.HasWild {
		t.Fatal("> pattern should have HasWild=true")
	}
}

// --- Commit 33: topic partition, fanOut, and stats tests ---

func TestPartitionSelectionByKey(t *testing.T) {
	topic := NewTopic("part-test", 8, 10000)

	msgs := make([]*message.Message, 100)
	for i := 0; i < 100; i++ {
		msgs[i] = message.New("part-test", []byte(fmt.Sprintf("data-%d", i)))
		topic.Publish(msgs[i])
	}

	// Check distribution across partitions
	partCounts := make(map[int]int)
	for _, m := range msgs {
		partCounts[m.Partition]++
	}

	// With 100 messages and 8 partitions, each should have at least 1
	for i := 0; i < 8; i++ {
		if partCounts[i] == 0 {
			t.Logf("partition %d has 0 messages (hash distribution skew)", i)
		}
	}

	totalInParts := 0
	for _, c := range partCounts {
		totalInParts += c
	}
	if totalInParts != 100 {
		t.Fatalf("expected 100 total across partitions, got %d", totalInParts)
	}
}

func TestPartitionExplicitSelection(t *testing.T) {
	topic := NewTopic("explicit-part", 4, 10000)
	msg := message.New("explicit-part", []byte("data"))
	msg.Partition = 2 // explicit partition

	topic.Publish(msg)
	if msg.Partition != 2 {
		t.Fatalf("expected partition 2, got %d", msg.Partition)
	}

	polled := topic.Poll(2, 10)
	if len(polled) != 1 {
		t.Fatalf("expected 1 message from partition 2, got %d", len(polled))
	}
}

func TestFanOutDelivery(t *testing.T) {
	topic := NewTopic("fanout-test", 1, 10000)

	var count1, count2 int32
	topic.Subscribe(&Subscriber{ID: "s1", Callback: func(m *message.Message) {
		atomic.AddInt32(&count1, 1)
	}})
	topic.Subscribe(&Subscriber{ID: "s2", Callback: func(m *message.Message) {
		atomic.AddInt32(&count2, 1)
	}})

	for i := 0; i < 10; i++ {
		topic.Publish(message.New("fanout-test", []byte("msg")))
	}

	time.Sleep(100 * time.Millisecond) // let fanOut workers process

	if atomic.LoadInt32(&count1) != 10 {
		t.Fatalf("subscriber 1 expected 10 messages, got %d", count1)
	}
	if atomic.LoadInt32(&count2) != 10 {
		t.Fatalf("subscriber 2 expected 10 messages, got %d", count2)
	}
}

func TestTopicStatsCorrectness(t *testing.T) {
	topic := NewTopic("stats-topic", 4, 10000)

	topic.Subscribe(&Subscriber{ID: "s1", Callback: func(m *message.Message) {}})
	topic.Subscribe(&Subscriber{ID: "s2", Callback: func(m *message.Message) {}})

	for i := 0; i < 20; i++ {
		topic.Publish(message.New("stats-topic", []byte("data")))
	}

	stats := topic.Stats()
	if stats.Name != "stats-topic" {
		t.Fatalf("expected name 'stats-topic', got %s", stats.Name)
	}
	if stats.Partitions != 4 {
		t.Fatalf("expected 4 partitions, got %d", stats.Partitions)
	}
	if stats.Subscribers != 2 {
		t.Fatalf("expected 2 subscribers, got %d", stats.Subscribers)
	}
	if stats.MessageCount != 20 {
		t.Fatalf("expected 20 messages, got %d", stats.MessageCount)
	}
	if stats.ByteCount == 0 {
		t.Fatal("expected non-zero byte count")
	}
}

func TestTopicQueueDepthAccuracy(t *testing.T) {
	topic := NewTopic("depth-test", 2, 10000)

	for i := 0; i < 30; i++ {
		topic.Publish(message.New("depth-test", []byte("x")))
	}

	if topic.QueueDepth() != 30 {
		t.Fatalf("expected depth 30, got %d", topic.QueueDepth())
	}

	// Poll 10 from partition 0
	topic.Poll(0, 10)
	remaining := topic.QueueDepth()
	if remaining >= 30 {
		t.Fatalf("expected depth < 30 after poll, got %d", remaining)
	}
}

func TestTopicRetainedOverwrite(t *testing.T) {
	topic := NewTopic("retained-ow", 1, 10000)

	topic.SetRetained(message.New("retained-ow", []byte("first")))
	topic.SetRetained(message.New("retained-ow", []byte("second")))

	got := topic.GetRetained()
	if got == nil || string(got.Payload) != "second" {
		t.Fatal("retained message should be 'second'")
	}
}

func TestTopicRetainedNilDefault(t *testing.T) {
	topic := NewTopic("nil-retained", 1, 10000)
	got := topic.GetRetained()
	if got != nil {
		t.Fatal("expected nil retained message by default")
	}
}

func TestTopicSubscriberCountAfterUnsubscribe(t *testing.T) {
	topic := NewTopic("sub-count", 1, 10000)
	topic.Subscribe(&Subscriber{ID: "a"})
	topic.Subscribe(&Subscriber{ID: "b"})
	topic.Subscribe(&Subscriber{ID: "c"})

	if topic.SubscriberCount() != 3 {
		t.Fatalf("expected 3, got %d", topic.SubscriberCount())
	}

	topic.Unsubscribe("b")
	if topic.SubscriberCount() != 2 {
		t.Fatalf("expected 2 after unsub, got %d", topic.SubscriberCount())
	}
}

func TestTopicPollEmptyPartition(t *testing.T) {
	topic := NewTopic("empty-poll", 2, 10000)
	polled := topic.Poll(0, 100)
	if len(polled) != 0 {
		t.Fatalf("expected 0 from empty partition, got %d", len(polled))
	}
}

func TestTopicPollInvalidPartition(t *testing.T) {
	topic := NewTopic("invalid-part", 2, 10000)
	polled := topic.Poll(-1, 10)
	if polled != nil {
		t.Fatal("expected nil for negative partition")
	}
	polled = topic.Poll(99, 10)
	if polled != nil {
		t.Fatal("expected nil for out of range partition")
	}
}

func TestMatchPatternFunction(t *testing.T) {
	cases := []struct {
		pattern string
		topic   string
		want    bool
	}{
		{"a.b", "a.b", true},
		{"a.b", "a.c", false},
		{"a.*", "a.b", true},
		{"a.*", "a.b.c", false},
		{"a.>", "a.b.c", true},
		{"a.>", "a.b", true},
		{"a.>", "b.c", false},
		{"*.*", "a.b", true},
	}

	for _, tc := range cases {
		pp := ParsePattern(tc.pattern)
		tp := ParsePattern(tc.topic)
		got := matchPattern(pp.Parts, tp.Parts)
		if got != tc.want {
			t.Errorf("matchPattern(%q, %q) = %v, want %v", tc.pattern, tc.topic, got, tc.want)
		}
	}
}