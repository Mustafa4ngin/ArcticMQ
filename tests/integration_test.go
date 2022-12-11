package tests

import (
	"sync"
	"testing"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/broker"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/client"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/config"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/consumer"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/dlq"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/metrics"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/queue"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/server"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/storage"
)

func startIntegrationServer(t *testing.T) (*server.Server, *broker.Broker, string) {
	cfg := &config.ServerConfig{
		Host:           "127.0.0.1",
		Port:           0,
		MaxConnections: 100,
		ReadTimeout:    5 * time.Second,
		WriteTimeout:   5 * time.Second,
		IdleTimeout:    30 * time.Second,
		MaxMessageSize: 1 << 20,
	}
	b := broker.New(&config.BrokerConfig{
		MaxTopics:         100,
		MaxPartitions:     16,
		DefaultPartitions: 4,
		MaxSubscribers:    1000,
		MessageTTL:        time.Hour,
		CleanupInterval:   time.Minute,
	})
	m := metrics.NewRegistry()
	srv := server.NewServer(cfg, b, m)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	return srv, b, srv.Addr()
}

func TestIntegrationEndToEnd(t *testing.T) {
	srv, _, addr := startIntegrationServer(t)
	defer srv.Stop()

	c := client.New(client.DefaultOptions(addr))
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if err := c.Ping(); err != nil {
		t.Fatal("ping failed:", err)
	}

	if err := c.CreateTopic("integration-test"); err != nil {
		t.Fatal("create topic failed:", err)
	}

	for i := 0; i < 10; i++ {
		msg := message.New("integration-test", []byte{byte(i)})
		if err := c.Publish(msg); err != nil {
			t.Fatalf("publish %d failed: %v", i, err)
		}
	}

	if err := c.Subscribe("integration-test", "test-group"); err != nil {
		t.Fatal("subscribe failed:", err)
	}

	if err := c.Unsubscribe("integration-test"); err != nil {
		t.Fatal("unsubscribe failed:", err)
	}

	if err := c.DeleteTopic("integration-test"); err != nil {
		t.Fatal("delete topic failed:", err)
	}
}

func TestIntegrationMultipleClients(t *testing.T) {
	srv, _, addr := startIntegrationServer(t)
	defer srv.Stop()

	const numClients = 5
	const msgsPerClient = 20

	publisher := client.New(client.DefaultOptions(addr))
	publisher.Connect()
	defer publisher.Close()
	publisher.CreateTopic("multi-client")

	var wg sync.WaitGroup
	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c := client.New(client.DefaultOptions(addr))
			if err := c.Connect(); err != nil {
				t.Errorf("client %d connect failed: %v", id, err)
				return
			}
			defer c.Close()

			for j := 0; j < msgsPerClient; j++ {
				msg := message.New("multi-client", []byte{byte(id), byte(j)})
				if err := c.Publish(msg); err != nil {
					t.Errorf("client %d publish %d failed: %v", id, j, err)
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestIntegrationConnectionPool(t *testing.T) {
	srv, _, addr := startIntegrationServer(t)
	defer srv.Stop()

	pool := client.NewPool(client.DefaultOptions(addr), 3)
	defer pool.Close()

	c1, err := pool.Get()
	if err != nil {
		t.Fatal(err)
	}
	c1.Ping()
	pool.Put(c1)

	c2, err := pool.Get()
	if err != nil {
		t.Fatal(err)
	}
	if c2 != c1 {
		t.Fatal("should reuse pooled connection")
	}
	pool.Put(c2)
}

func TestIntegrationQueueWithBroker(t *testing.T) {
	b := broker.New(&config.BrokerConfig{
		MaxTopics:         100,
		MaxPartitions:     16,
		DefaultPartitions: 4,
		MaxSubscribers:    1000,
		MessageTTL:        time.Hour,
		CleanupInterval:   time.Minute,
	})
	defer b.Close()

	b.CreateTopic("queue-test", 4)

	pq := queue.NewPriority(1000)
	for i := 0; i < 100; i++ {
		prio := message.Priority(i % 4)
		msg := message.NewWithPriority("queue-test", []byte{byte(i)}, prio)
		pq.Enqueue(msg)
	}

	for pq.Len() > 0 {
		msg := pq.Dequeue()
		if err := b.Publish("queue-test", msg); err != nil {
			t.Fatalf("publish from priority queue failed: %v", err)
		}
	}

	stats, _ := b.TopicStats("queue-test")
	if stats.MessageCount != 100 {
		t.Fatalf("expected 100 messages, got %d", stats.MessageCount)
	}
}

func TestIntegrationConsumerGroupWithBroker(t *testing.T) {
	b := broker.New(&config.BrokerConfig{
		MaxTopics:         100,
		MaxPartitions:     16,
		DefaultPartitions: 4,
		MaxSubscribers:    1000,
		MessageTTL:        time.Hour,
		CleanupInterval:   time.Minute,
	})
	defer b.Close()

	topic, _ := b.CreateTopic("cg-test", 4)
	group := consumer.NewGroup("cg-1", "cg-test", topic.PartitionCount())
	offsets := consumer.NewOffsetStore()

	group.Join("worker-1")
	group.Join("worker-2")

	for i := 0; i < 20; i++ {
		b.Publish("cg-test", message.New("cg-test", []byte{byte(i)}))
	}

	assignment := group.GetAssignment("worker-1")
	for _, p := range assignment {
		msgs := topic.Poll(p, 100)
		for _, m := range msgs {
			offsets.Commit("cg-1", p, m.Sequence, "")
		}
	}

	allOffsets := offsets.FetchAll("cg-1")
	if len(allOffsets) == 0 {
		t.Log("no offsets committed (messages may have landed in worker-2's partitions)")
	}
}

func TestIntegrationDLQWithRetry(t *testing.T) {
	deadLetterQ := dlq.New(1000, true)
	policy := &dlq.RetryPolicy{
		MaxRetries:     3,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     10 * time.Millisecond,
		Multiplier:     1.0,
		Strategy:       0, // Fixed
	}
	rm := dlq.NewRetryManager(policy, deadLetterQ)

	for i := 0; i < 5; i++ {
		msg := message.New("orders", []byte{byte(i)})
		rm.Submit(msg, "processing error")
	}

	time.Sleep(5 * time.Millisecond)
	ready := rm.PollReady()
	if len(ready) != 5 {
		t.Fatalf("expected 5 ready for retry, got %d", len(ready))
	}

	for _, msg := range ready {
		msg.Attempts = 3
		rm.Submit(msg, "still failing")
	}

	if deadLetterQ.Len() != 5 {
		t.Fatalf("expected 5 in DLQ after max retries, got %d", deadLetterQ.Len())
	}
}

func TestIntegrationStorageWALWithIndex(t *testing.T) {
	dir := t.TempDir()

	wal, err := storage.NewWAL(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}

	idx, err := storage.NewIndex(dir + "/test.idx")
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 50; i++ {
		rec := &storage.WALRecord{
			Type:  storage.RecordPut,
			Key:   []byte("msg-" + string(rune('0'+i%10))),
			Value: []byte{byte(i)},
		}
		seq, err := wal.Append(rec)
		if err != nil {
			t.Fatal(err)
		}
		idx.Append(int64(seq), time.Now().UnixNano(), 1)
	}

	wal.Sync()
	wal.Close()
	idx.Save()

	if idx.Len() != 50 {
		t.Fatalf("expected 50 index entries, got %d", idx.Len())
	}

	idx2, _ := storage.NewIndex(dir + "/test.idx")
	if idx2.Len() != 50 {
		t.Fatalf("expected 50 after reload, got %d", idx2.Len())
	}
}

func TestIntegrationMetricsWithBroker(t *testing.T) {
	m := metrics.NewRegistry()
	b := broker.New(&config.BrokerConfig{
		MaxTopics:         100,
		MaxPartitions:     16,
		DefaultPartitions: 4,
		MaxSubscribers:    1000,
		MessageTTL:        time.Hour,
		CleanupInterval:   time.Minute,
	})
	defer b.Close()

	b.CreateTopic("metrics-test", 2)

	pubCounter := m.Counter("messages_published", nil)
	for i := 0; i < 50; i++ {
		b.Publish("metrics-test", message.New("metrics-test", []byte{byte(i)}))
		pubCounter.Inc()
	}

	if pubCounter.Value() != 50 {
		t.Fatalf("expected 50, got %d", pubCounter.Value())
	}

	snap := m.Snapshot()
	if len(snap.Counters) == 0 {
		t.Fatal("expected counters in snapshot")
	}
}

func TestIntegrationRouterWithBroker(t *testing.T) {
	b := broker.New(&config.BrokerConfig{
		MaxTopics:         100,
		MaxPartitions:     16,
		DefaultPartitions: 4,
		MaxSubscribers:    1000,
		MessageTTL:        time.Hour,
		CleanupInterval:   time.Minute,
	})
	defer b.Close()

	b.CreateTopic("events.user.login", 1)
	b.CreateTopic("events.user.logout", 1)
	b.CreateTopic("events.system.alert", 1)

	var matched []string
	var mu sync.Mutex

	b.AddRoute("watcher", "events.user.*", func(topic string) {
		mu.Lock()
		matched = append(matched, topic)
		mu.Unlock()
	})

	b.Publish("events.user.login", message.New("events.user.login", []byte("login")))
	b.Publish("events.user.logout", message.New("events.user.logout", []byte("logout")))
	b.Publish("events.system.alert", message.New("events.system.alert", []byte("alert")))

	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(matched) != 2 {
		t.Fatalf("expected 2 matches for events.user.*, got %d", len(matched))
	}
}

func TestIntegrationDelayQueueWithBroker(t *testing.T) {
	b := broker.New(&config.BrokerConfig{
		MaxTopics:         100,
		MaxPartitions:     16,
		DefaultPartitions: 4,
		MaxSubscribers:    1000,
		MessageTTL:        time.Hour,
		CleanupInterval:   time.Minute,
	})
	defer b.Close()

	b.CreateTopic("delayed", 1)

	dq := queue.NewDelay()
	defer dq.Stop()

	for i := 0; i < 5; i++ {
		msg := message.NewDelayed("delayed", []byte{byte(i)}, time.Duration(i)*time.Millisecond)
		dq.Schedule(msg)
	}

	time.Sleep(10 * time.Millisecond)
	ready := dq.PollReady()
	for _, msg := range ready {
		b.Publish("delayed", msg)
	}
}