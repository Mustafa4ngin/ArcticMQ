package server

import (
	"crypto/rand"
	"encoding/hex"
	"log"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/broker"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/config"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/metrics"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/protocol"
)

type Server struct {
	mu       sync.Mutex
	config   *config.ServerConfig
	listener net.Listener
	pool     *ConnPool
	handler  *Handler
	metrics  *metrics.Registry
	running  bool
	stopCh   chan struct{}
}

func NewServer(cfg *config.ServerConfig, b *broker.Broker, m *metrics.Registry) *Server {
	return &Server{
		config:  cfg,
		pool:    NewConnPool(cfg.MaxConnections),
		handler: NewHandler(b, m),
		metrics: m,
		stopCh:  make(chan struct{}),
	}
}

func (s *Server) Start() error {
	addr := net.JoinHostPort(s.config.Host, strconv.Itoa(s.config.Port))
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.listener = ln
	s.running = true
	s.mu.Unlock()

	go s.acceptLoop()
	go s.idleReaper()

	return nil
}

func (s *Server) Stop() {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return
	}
	s.running = false
	close(s.stopCh)
	s.listener.Close()
	s.mu.Unlock()

	s.pool.CloseAll()
}

func (s *Server) IsRunning() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running
}

func (s *Server) ConnectionCount() int {
	return s.pool.Count()
}

func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *Server) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.stopCh:
				return
			default:
				log.Printf("accept error: %v", err)
				continue
			}
		}

		connID := generateConnID()
		c := NewConnection(connID, conn)

		if !s.pool.Add(c) {
			conn.Close()
			s.metrics.Counter("connections_rejected", nil).Inc()
			continue
		}

		s.metrics.Counter("connections_accepted", nil).Inc()
		s.metrics.Gauge("active_connections", nil).Inc()

		go s.handleConnection(c)
	}
}

func (s *Server) handleConnection(conn *Connection) {
	defer func() {
		conn.Close()
		s.pool.Remove(conn.ID)
		s.metrics.Gauge("active_connections", nil).Dec()
	}()

	for {
		select {
		case <-s.stopCh:
			return
		default:
		}

		conn.Conn.SetReadDeadline(time.Now().Add(s.config.ReadTimeout))
		frame, err := protocol.ReadFrame(conn.Conn)
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			return
		}

		conn.AddBytesRead(frame.Size())

		response := s.handler.HandleFrame(conn, frame)
		if response != nil {
			conn.Conn.SetWriteDeadline(time.Now().Add(s.config.WriteTimeout))
			if err := protocol.WriteFrame(conn.Conn, response); err != nil {
				return
			}
			conn.AddBytesWritten(response.Size())
		}
	}
}

func (s *Server) idleReaper() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			closed := s.pool.CloseIdle(s.config.IdleTimeout)
			if closed > 0 {
				s.metrics.Counter("connections_idle_closed", nil).Add(int64(closed))
			}
		}
	}
}

func generateConnID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}