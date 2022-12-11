package server

import (
	"net"
	"testing"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/broker"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/config"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/metrics"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/protocol"
)

func testServerConfig() *config.ServerConfig {
	return &config.ServerConfig{
		Host:           "127.0.0.1",
		Port:           0,
		MaxConnections: 100,
		ReadTimeout:    5 * time.Second,
		WriteTimeout:   5 * time.Second,
		IdleTimeout:    30 * time.Second,
		MaxMessageSize: 1 << 20,
	}
}

func testBroker() *broker.Broker {
	return broker.New(&config.BrokerConfig{
		MaxTopics:         100,
		MaxPartitions:     16,
		DefaultPartitions: 4,
		MaxSubscribers:    1000,
		MessageTTL:        time.Hour,
		CleanupInterval:   time.Minute,
	})
}

func startTestServer(t *testing.T) (*Server, string) {
	cfg := testServerConfig()
	b := testBroker()
	m := metrics.NewRegistry()

	srv := NewServer(cfg, b, m)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}

	return srv, srv.Addr()
}

func TestServerStartStop(t *testing.T) {
	srv, _ := startTestServer(t)
	defer srv.Stop()

	if !srv.IsRunning() {
		t.Fatal("server should be running")
	}

	srv.Stop()
	if srv.IsRunning() {
		t.Fatal("server should not be running after stop")
	}
}

func TestServerAcceptConnection(t *testing.T) {
	srv, addr := startTestServer(t)
	defer srv.Stop()

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)
	if srv.ConnectionCount() != 1 {
		t.Fatalf("expected 1 connection, got %d", srv.ConnectionCount())
	}
}

func TestServerPingPong(t *testing.T) {
	srv, addr := startTestServer(t)
	defer srv.Stop()

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ping := protocol.NewFrame(protocol.CmdPing, nil)
	if err := protocol.WriteFrame(conn, ping); err != nil {
		t.Fatal(err)
	}

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatal(err)
	}

	if resp.Command != protocol.CmdPong {
		t.Fatalf("expected PONG, got %s", resp.Command)
	}
}

func TestServerCreateTopic(t *testing.T) {
	srv, addr := startTestServer(t)
	defer srv.Stop()

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	payload := protocol.EncodeTopicName("test-topic")
	frame := protocol.NewFrame(protocol.CmdCreateTopic, payload)
	protocol.WriteFrame(conn, frame)

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Command != protocol.CmdOK {
		t.Fatalf("expected OK, got %s", resp.Command)
	}
}

func TestServerPublish(t *testing.T) {
	srv, addr := startTestServer(t)
	defer srv.Stop()

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	createPayload := protocol.EncodeTopicName("pub-topic")
	protocol.WriteFrame(conn, protocol.NewFrame(protocol.CmdCreateTopic, createPayload))
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	protocol.ReadFrame(conn)

	pubMsg := message.New("pub-topic", []byte("hello world"))
	pubFrame := protocol.NewFrame(protocol.CmdPublish, protocol.EncodePublish(pubMsg))
	protocol.WriteFrame(conn, pubFrame)

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp, err := protocol.ReadFrame(conn)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Command != protocol.CmdOK {
		if resp.Command == protocol.CmdError {
			_, errMsg, _ := protocol.DecodeError(resp.Payload)
			t.Fatalf("expected OK, got ERROR: %s", errMsg)
		}
		t.Fatalf("expected OK, got %s", resp.Command)
	}
}

func TestServerMultipleConnections(t *testing.T) {
	srv, addr := startTestServer(t)
	defer srv.Stop()

	conns := make([]net.Conn, 5)
	for i := 0; i < 5; i++ {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = c
	}
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()

	time.Sleep(50 * time.Millisecond)
	if srv.ConnectionCount() != 5 {
		t.Fatalf("expected 5, got %d", srv.ConnectionCount())
	}
}

func TestServerUnknownCommand(t *testing.T) {
	srv, addr := startTestServer(t)
	defer srv.Stop()

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	frame := protocol.NewFrame(CommandType(255), []byte("unknown"))
	protocol.WriteFrame(conn, frame)

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp, _ := protocol.ReadFrame(conn)
	if resp.Command != protocol.CmdError {
		t.Fatalf("expected ERROR, got %s", resp.Command)
	}
}

func TestConnectionPool(t *testing.T) {
	pool := NewConnPool(3)

	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	conn1 := NewConnection("c1", c1)
	conn2 := NewConnection("c2", c2)

	if !pool.Add(conn1) {
		t.Fatal("should accept conn1")
	}
	if !pool.Add(conn2) {
		t.Fatal("should accept conn2")
	}
	if pool.Count() != 2 {
		t.Fatalf("expected 2, got %d", pool.Count())
	}

	pool.Remove("c1")
	if pool.Count() != 1 {
		t.Fatalf("expected 1, got %d", pool.Count())
	}
}

func TestConnectionPoolFull(t *testing.T) {
	pool := NewConnPool(1)

	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	pool.Add(NewConnection("c1", c1))
	if pool.Add(NewConnection("c2", c2)) {
		t.Fatal("should reject when full")
	}
}

func TestConnectionStats(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	conn := NewConnection("test", c1)
	conn.AddBytesRead(100)
	conn.AddBytesWritten(200)
	conn.IncrementRequests()
	conn.IncrementRequests()

	stats := conn.Stats()
	if stats.BytesRead != 100 {
		t.Fatalf("expected 100, got %d", stats.BytesRead)
	}
	if stats.BytesWritten != 200 {
		t.Fatalf("expected 200, got %d", stats.BytesWritten)
	}
	if stats.RequestCount != 2 {
		t.Fatalf("expected 2, got %d", stats.RequestCount)
	}
}

func TestConnectionSubscriptions(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	conn := NewConnection("test", c1)
	conn.Subscribe("orders")
	conn.Subscribe("events")

	topics := conn.SubscribedTopics()
	if len(topics) != 2 {
		t.Fatalf("expected 2, got %d", len(topics))
	}

	conn.Unsubscribe("orders")
	topics = conn.SubscribedTopics()
	if len(topics) != 1 {
		t.Fatalf("expected 1, got %d", len(topics))
	}
}

func TestConnectionIdle(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	conn := NewConnection("test", c1)
	time.Sleep(20 * time.Millisecond)

	if !conn.IsIdle(10 * time.Millisecond) {
		t.Fatal("should be idle")
	}

	conn.Touch()
	if conn.IsIdle(time.Second) {
		t.Fatal("should not be idle after touch")
	}
}

type CommandType = protocol.CommandType

// ensure message import is used
var _ = message.New