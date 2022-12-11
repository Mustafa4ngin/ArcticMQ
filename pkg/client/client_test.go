package client

import (
	"testing"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/broker"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/config"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/metrics"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/server"
)

func startServer(t *testing.T) (*server.Server, string) {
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
	return srv, srv.Addr()
}

func TestClientConnectClose(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}

	if !c.IsConnected() {
		t.Fatal("should be connected")
	}

	c.Close()
	if c.IsConnected() {
		t.Fatal("should not be connected after close")
	}
}

func TestClientPing(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	c.Connect()
	defer c.Close()

	if err := c.Ping(); err != nil {
		t.Fatal(err)
	}
}

func TestClientCreateTopic(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	c.Connect()
	defer c.Close()

	if err := c.CreateTopic("test-topic"); err != nil {
		t.Fatal(err)
	}
}

func TestClientDeleteTopic(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	c.Connect()
	defer c.Close()

	c.CreateTopic("delete-me")
	if err := c.DeleteTopic("delete-me"); err != nil {
		t.Fatal(err)
	}
}

func TestClientPublish(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	c.Connect()
	defer c.Close()

	c.CreateTopic("pub-test")
	msg := message.New("pub-test", []byte("hello from client"))
	if err := c.Publish(msg); err != nil {
		t.Fatal(err)
	}
}

func TestClientSubscribe(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	c.Connect()
	defer c.Close()

	c.CreateTopic("sub-test")
	if err := c.Subscribe("sub-test", "group-1"); err != nil {
		t.Fatal(err)
	}
}

func TestClientUnsubscribe(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	c.Connect()
	defer c.Close()

	c.CreateTopic("unsub-test")
	c.Subscribe("unsub-test", "g1")
	if err := c.Unsubscribe("unsub-test"); err != nil {
		t.Fatal(err)
	}
}

func TestClientAck(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	c.Connect()
	defer c.Close()

	if err := c.Ack("msg-123"); err != nil {
		t.Fatal(err)
	}
}

func TestClientNotConnected(t *testing.T) {
	c := New(DefaultOptions("localhost:0"))
	if err := c.Ping(); err != ErrNotConnected {
		t.Fatalf("expected ErrNotConnected, got %v", err)
	}
}

func TestClientPublishToNonexistentTopic(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	c.Connect()
	defer c.Close()

	msg := message.New("nonexistent", []byte("data"))
	err := c.Publish(msg)
	if err == nil {
		t.Fatal("expected error for nonexistent topic")
	}
}

func TestClientMultipleOps(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	c := New(DefaultOptions(addr))
	c.Connect()
	defer c.Close()

	if err := c.Ping(); err != nil {
		t.Fatal(err)
	}

	c.CreateTopic("multi-1")
	c.CreateTopic("multi-2")

	for i := 0; i < 10; i++ {
		msg := message.New("multi-1", []byte{byte(i)})
		if err := c.Publish(msg); err != nil {
			t.Fatalf("publish %d failed: %v", i, err)
		}
	}
}

func TestPoolGetPut(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	pool := NewPool(DefaultOptions(addr), 5)
	defer pool.Close()

	c, err := pool.Get()
	if err != nil {
		t.Fatal(err)
	}

	if pool.Size() != 1 {
		t.Fatalf("expected 1, got %d", pool.Size())
	}

	pool.Put(c)
	if pool.IdleCount() != 1 {
		t.Fatalf("expected 1 idle, got %d", pool.IdleCount())
	}
}

func TestPoolReuse(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	pool := NewPool(DefaultOptions(addr), 5)
	defer pool.Close()

	c1, _ := pool.Get()
	pool.Put(c1)

	c2, _ := pool.Get()
	if c2 != c1 {
		t.Fatal("should reuse idle connection")
	}
}

func TestPoolExhausted(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	pool := NewPool(DefaultOptions(addr), 2)
	defer pool.Close()

	pool.Get()
	pool.Get()

	_, err := pool.Get()
	if err != ErrPoolExhausted {
		t.Fatalf("expected ErrPoolExhausted, got %v", err)
	}
}

func TestPoolClose(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	pool := NewPool(DefaultOptions(addr), 5)
	pool.Get()
	pool.Close()

	_, err := pool.Get()
	if err != ErrPoolClosed {
		t.Fatalf("expected ErrPoolClosed, got %v", err)
	}
}

func TestPoolSize(t *testing.T) {
	srv, addr := startServer(t)
	defer srv.Stop()

	pool := NewPool(DefaultOptions(addr), 10)
	defer pool.Close()

	for i := 0; i < 5; i++ {
		pool.Get()
	}

	if pool.Size() != 5 {
		t.Fatalf("expected 5, got %d", pool.Size())
	}
}