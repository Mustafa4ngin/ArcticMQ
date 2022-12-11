package server

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type ConnState uint8

const (
	ConnActive   ConnState = 0
	ConnIdle     ConnState = 1
	ConnClosing  ConnState = 2
	ConnClosed   ConnState = 3
)

type Connection struct {
	mu          sync.Mutex
	ID          string
	Conn        net.Conn
	State       ConnState
	CreatedAt   time.Time
	LastActive  time.Time
	BytesRead   uint64
	BytesWritten uint64
	RequestCount uint64
	Subscriptions map[string]bool
	ClientID    string
}

func NewConnection(id string, conn net.Conn) *Connection {
	now := time.Now()
	return &Connection{
		ID:            id,
		Conn:          conn,
		State:         ConnActive,
		CreatedAt:     now,
		LastActive:    now,
		Subscriptions: make(map[string]bool),
	}
}

func (c *Connection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.State == ConnClosed {
		return nil
	}
	c.State = ConnClosed
	return c.Conn.Close()
}

func (c *Connection) AddBytesRead(n int) {
	atomic.AddUint64(&c.BytesRead, uint64(n))
}

func (c *Connection) AddBytesWritten(n int) {
	atomic.AddUint64(&c.BytesWritten, uint64(n))
}

func (c *Connection) IncrementRequests() {
	atomic.AddUint64(&c.RequestCount, 1)
}

func (c *Connection) Touch() {
	c.mu.Lock()
	c.LastActive = time.Now()
	c.mu.Unlock()
}

func (c *Connection) IsIdle(timeout time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Since(c.LastActive) > timeout
}

func (c *Connection) Subscribe(topic string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Subscriptions[topic] = true
}

func (c *Connection) Unsubscribe(topic string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.Subscriptions, topic)
}

func (c *Connection) SubscribedTopics() []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	topics := make([]string, 0, len(c.Subscriptions))
	for t := range c.Subscriptions {
		topics = append(topics, t)
	}
	return topics
}

func (c *Connection) Stats() ConnStats {
	return ConnStats{
		ID:            c.ID,
		RemoteAddr:    c.Conn.RemoteAddr().String(),
		BytesRead:     atomic.LoadUint64(&c.BytesRead),
		BytesWritten:  atomic.LoadUint64(&c.BytesWritten),
		RequestCount:  atomic.LoadUint64(&c.RequestCount),
		CreatedAt:     c.CreatedAt,
	}
}

type ConnStats struct {
	ID           string
	RemoteAddr   string
	BytesRead    uint64
	BytesWritten uint64
	RequestCount uint64
	CreatedAt    time.Time
}

type ConnPool struct {
	mu    sync.RWMutex
	conns map[string]*Connection
	max   int
}

func NewConnPool(maxConns int) *ConnPool {
	return &ConnPool{
		conns: make(map[string]*Connection),
		max:   maxConns,
	}
}

func (p *ConnPool) Add(conn *Connection) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(p.conns) >= p.max {
		return false
	}
	p.conns[conn.ID] = conn
	return true
}

func (p *ConnPool) Remove(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, id)
}

func (p *ConnPool) Get(id string) (*Connection, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	c, ok := p.conns[id]
	return c, ok
}

func (p *ConnPool) Count() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.conns)
}

func (p *ConnPool) CloseIdle(timeout time.Duration) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	closed := 0
	for id, conn := range p.conns {
		if conn.IsIdle(timeout) {
			conn.Close()
			delete(p.conns, id)
			closed++
		}
	}
	return closed
}

func (p *ConnPool) CloseAll() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, conn := range p.conns {
		conn.Close()
	}
	p.conns = make(map[string]*Connection)
}