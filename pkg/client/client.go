package client

import (
	"errors"
	"net"
	"sync"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/protocol"
)

var (
	ErrNotConnected  = errors.New("client not connected")
	ErrTimeout       = errors.New("operation timed out")
	ErrServerError   = errors.New("server returned error")
)

type Options struct {
	Addr         string
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	DialTimeout  time.Duration
	MaxRetries   int
}

func DefaultOptions(addr string) *Options {
	return &Options{
		Addr:         addr,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		DialTimeout:  5 * time.Second,
		MaxRetries:   3,
	}
}

type Client struct {
	mu       sync.Mutex
	writeMu  sync.Mutex
	opts     *Options
	conn     net.Conn
	connected bool
}

func New(opts *Options) *Client {
	return &Client{
		opts: opts,
	}
}

func (c *Client) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.connected {
		return nil
	}

	conn, err := net.DialTimeout("tcp", c.opts.Addr, c.opts.DialTimeout)
	if err != nil {
		return err
	}

	c.conn = conn
	c.connected = true
	return nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.connected {
		return nil
	}
	c.connected = false
	return c.conn.Close()
}

func (c *Client) IsConnected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

func (c *Client) Ping() error {
	resp, err := c.sendCommand(protocol.CmdPing, nil)
	if err != nil {
		return err
	}
	if resp.Command != protocol.CmdPong {
		return ErrServerError
	}
	return nil
}

func (c *Client) CreateTopic(name string) error {
	payload := protocol.EncodeTopicName(name)
	resp, err := c.sendCommand(protocol.CmdCreateTopic, payload)
	if err != nil {
		return err
	}
	return checkResponse(resp)
}

func (c *Client) DeleteTopic(name string) error {
	payload := protocol.EncodeTopicName(name)
	resp, err := c.sendCommand(protocol.CmdDeleteTopic, payload)
	if err != nil {
		return err
	}
	return checkResponse(resp)
}

func (c *Client) Publish(msg *message.Message) error {
	payload := protocol.EncodePublish(msg)
	resp, err := c.sendCommand(protocol.CmdPublish, payload)
	if err != nil {
		return err
	}
	return checkResponse(resp)
}

func (c *Client) Subscribe(topic, groupID string) error {
	payload := protocol.EncodeSubscribe(topic, groupID)
	resp, err := c.sendCommand(protocol.CmdSubscribe, payload)
	if err != nil {
		return err
	}
	return checkResponse(resp)
}

func (c *Client) Unsubscribe(topic string) error {
	payload := protocol.EncodeTopicName(topic)
	resp, err := c.sendCommand(protocol.CmdUnsubscribe, payload)
	if err != nil {
		return err
	}
	return checkResponse(resp)
}

func (c *Client) Ack(messageID string) error {
	payload := protocol.EncodeAck(messageID)
	resp, err := c.sendCommand(protocol.CmdAck, payload)
	if err != nil {
		return err
	}
	return checkResponse(resp)
}

func (c *Client) Fetch(topic string, maxMessages int, timeout time.Duration) error {
	payload := protocol.EncodeFetch(topic, maxMessages, timeout.Milliseconds())
	resp, err := c.sendCommand(protocol.CmdFetchMessages, payload)
	if err != nil {
		return err
	}
	return checkResponse(resp)
}

func (c *Client) sendCommand(cmd protocol.CommandType, payload []byte) (*protocol.Frame, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	c.mu.Lock()
	if !c.connected {
		c.mu.Unlock()
		return nil, ErrNotConnected
	}
	conn := c.conn
	c.mu.Unlock()

	frame := protocol.NewFrame(cmd, payload)

	conn.SetWriteDeadline(time.Now().Add(c.opts.WriteTimeout))
	if err := protocol.WriteFrame(conn, frame); err != nil {
		return nil, err
	}

	conn.SetReadDeadline(time.Now().Add(c.opts.ReadTimeout))
	resp, err := protocol.ReadFrame(conn)
	if err != nil {
		return nil, err
	}

	return resp, nil
}

func checkResponse(resp *protocol.Frame) error {
	if resp.Command == protocol.CmdError {
		_, msg, err := protocol.DecodeError(resp.Payload)
		if err != nil {
			return ErrServerError
		}
		return errors.New(msg)
	}
	if resp.Command != protocol.CmdOK {
		return ErrServerError
	}
	return nil
}