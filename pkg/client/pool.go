package client

import (
	"errors"
	"sync"
)

var (
	ErrPoolExhausted = errors.New("connection pool exhausted")
	ErrPoolClosed    = errors.New("connection pool is closed")
)

type Pool struct {
	mu      sync.Mutex
	opts    *Options
	clients map[*Client]struct{}
	idle    []*Client
	maxSize int
	created int
	closed  bool
}

func NewPool(opts *Options, maxSize int) *Pool {
	return &Pool{
		opts:    opts,
		clients: make(map[*Client]struct{}, maxSize),
		idle:    make([]*Client, 0, maxSize),
		maxSize: maxSize,
	}
}

func (p *Pool) Get() (*Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, ErrPoolClosed
	}

	if len(p.idle) > 0 {
		c := p.idle[len(p.idle)-1]
		p.idle = p.idle[:len(p.idle)-1]
		return c, nil
	}

	if p.created >= p.maxSize {
		return nil, ErrPoolExhausted
	}

	c := New(p.opts)
	if err := c.Connect(); err != nil {
		return nil, err
	}

	p.clients[c] = struct{}{}
	p.created++
	return c, nil
}

func (p *Pool) Put(c *Client) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		c.Close()
		return
	}

	if !c.IsConnected() {
		p.removeClient(c)
		return
	}

	p.idle = append(p.idle, c)
}

func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.closed = true

	for c := range p.clients {
		c.Close()
	}

	p.clients = nil
	p.idle = nil
}

func (p *Pool) Size() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.created
}

func (p *Pool) IdleCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}

func (p *Pool) removeClient(c *Client) {
	if _, ok := p.clients[c]; ok {
		delete(p.clients, c)
		p.created--
	}
}