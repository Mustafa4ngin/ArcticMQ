package server

import (
	"sync"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/broker"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/consumer"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/metrics"
	"github.com/Mustafa4ngin/ArcticMQ/pkg/protocol"
)

var cmdTagCache [256]map[string]string

func init() {
	for i := range cmdTagCache {
		cmdTagCache[i] = map[string]string{"cmd": protocol.CommandType(i).String()}
	}
}

type Handler struct {
	mu       sync.RWMutex
	broker   *broker.Broker
	groups   map[string]*consumer.Group
	offsets  *consumer.OffsetStore
	metrics  *metrics.Registry
}

func NewHandler(b *broker.Broker, m *metrics.Registry) *Handler {
	return &Handler{
		broker:  b,
		groups:  make(map[string]*consumer.Group),
		offsets: consumer.NewOffsetStore(),
		metrics: m,
	}
}

func (h *Handler) HandleFrame(conn *Connection, frame *protocol.Frame) *protocol.Frame {
	conn.IncrementRequests()
	conn.Touch()

	h.metrics.Counter("requests_total", cmdTagCache[frame.Command]).Inc()

	switch frame.Command {
	case protocol.CmdPublish:
		return h.handlePublish(conn, frame)
	case protocol.CmdSubscribe:
		return h.handleSubscribe(conn, frame)
	case protocol.CmdUnsubscribe:
		return h.handleUnsubscribe(conn, frame)
	case protocol.CmdCreateTopic:
		return h.handleCreateTopic(frame)
	case protocol.CmdDeleteTopic:
		return h.handleDeleteTopic(frame)
	case protocol.CmdListTopics:
		return h.handleListTopics()
	case protocol.CmdPing:
		return protocol.NewFrame(protocol.CmdPong, nil)
	case protocol.CmdAck:
		return h.handleAck(frame)
	case protocol.CmdFetchMessages:
		return h.handleFetch(frame)
	case protocol.CmdStats:
		return h.handleStats()
	default:
		return errorFrame(1, "unknown command")
	}
}

func (h *Handler) handlePublish(conn *Connection, frame *protocol.Frame) *protocol.Frame {
	msg, err := protocol.DecodePublish(frame.Payload)
	if err != nil {
		return errorFrame(100, "invalid publish payload: "+err.Error())
	}

	if err := h.broker.Publish(msg.Topic, msg); err != nil {
		h.metrics.Counter("publish_errors", nil).Inc()
		return errorFrame(101, "publish failed: "+err.Error())
	}

	h.metrics.Counter("messages_published", nil).Inc()
	return protocol.NewFrame(protocol.CmdOK, nil)
}

func (h *Handler) handleSubscribe(conn *Connection, frame *protocol.Frame) *protocol.Frame {
	topic, groupID, err := protocol.DecodeSubscribe(frame.Payload)
	if err != nil {
		return errorFrame(200, "invalid subscribe payload: "+err.Error())
	}

	sub := &broker.Subscriber{
		ID:      conn.ID,
		GroupID: groupID,
	}

	if err := h.broker.Subscribe(topic, sub); err != nil {
		return errorFrame(201, "subscribe failed: "+err.Error())
	}

	conn.Subscribe(topic)
	h.metrics.Counter("subscriptions", nil).Inc()

	return protocol.NewFrame(protocol.CmdOK, nil)
}

func (h *Handler) handleUnsubscribe(conn *Connection, frame *protocol.Frame) *protocol.Frame {
	topic, err := protocol.DecodeTopicName(frame.Payload)
	if err != nil {
		return errorFrame(300, "invalid topic name: "+err.Error())
	}

	h.broker.Unsubscribe(topic, conn.ID)
	conn.Unsubscribe(topic)

	return protocol.NewFrame(protocol.CmdOK, nil)
}

func (h *Handler) handleCreateTopic(frame *protocol.Frame) *protocol.Frame {
	name, err := protocol.DecodeTopicName(frame.Payload)
	if err != nil {
		return errorFrame(400, "invalid topic name: "+err.Error())
	}

	if _, err := h.broker.CreateTopic(name, 0); err != nil {
		return errorFrame(401, "create topic failed: "+err.Error())
	}

	h.metrics.Counter("topics_created", nil).Inc()
	return protocol.NewFrame(protocol.CmdOK, nil)
}

func (h *Handler) handleDeleteTopic(frame *protocol.Frame) *protocol.Frame {
	name, err := protocol.DecodeTopicName(frame.Payload)
	if err != nil {
		return errorFrame(500, "invalid topic name: "+err.Error())
	}

	if err := h.broker.DeleteTopic(name); err != nil {
		return errorFrame(501, "delete topic failed: "+err.Error())
	}

	return protocol.NewFrame(protocol.CmdOK, nil)
}

func (h *Handler) handleListTopics() *protocol.Frame {
	topics := h.broker.ListTopics()
	payload := encodeStringList(topics)
	return protocol.NewFrame(protocol.CmdOK, payload)
}

func (h *Handler) handleAck(frame *protocol.Frame) *protocol.Frame {
	_, err := protocol.DecodeAck(frame.Payload)
	if err != nil {
		return errorFrame(600, "invalid ack: "+err.Error())
	}
	h.metrics.Counter("acks_received", nil).Inc()
	return protocol.NewFrame(protocol.CmdOK, nil)
}

func (h *Handler) handleFetch(frame *protocol.Frame) *protocol.Frame {
	_, _, _, err := protocol.DecodeFetch(frame.Payload)
	if err != nil {
		return errorFrame(700, "invalid fetch: "+err.Error())
	}
	h.metrics.Counter("fetches", nil).Inc()
	return protocol.NewFrame(protocol.CmdOK, nil)
}

func (h *Handler) handleStats() *protocol.Frame {
	stats := h.broker.Stats()
	payload := encodeStats(stats)
	return protocol.NewFrame(protocol.CmdOK, payload)
}

func errorFrame(code uint32, msg string) *protocol.Frame {
	payload := protocol.EncodeError(code, msg)
	return protocol.NewFrameWithFlags(protocol.CmdError, protocol.FlagError, payload)
}

func encodeStringList(items []string) []byte {
	size := 4
	for _, s := range items {
		size += 4 + len(s)
	}

	buf := make([]byte, size)
	offset := 0

	buf[offset] = byte(len(items) >> 24)
	buf[offset+1] = byte(len(items) >> 16)
	buf[offset+2] = byte(len(items) >> 8)
	buf[offset+3] = byte(len(items))
	offset += 4

	for _, s := range items {
		buf[offset] = byte(len(s) >> 24)
		buf[offset+1] = byte(len(s) >> 16)
		buf[offset+2] = byte(len(s) >> 8)
		buf[offset+3] = byte(len(s))
		offset += 4
		copy(buf[offset:], s)
		offset += len(s)
	}
	return buf
}

func encodeStats(stats broker.BrokerStats) []byte {
	buf := make([]byte, 32)
	n := stats.TopicCount
	buf[0] = byte(n >> 24)
	buf[1] = byte(n >> 16)
	buf[2] = byte(n >> 8)
	buf[3] = byte(n)

	m := stats.TotalMessages
	buf[4] = byte(m >> 56)
	buf[5] = byte(m >> 48)
	buf[6] = byte(m >> 40)
	buf[7] = byte(m >> 32)
	buf[8] = byte(m >> 24)
	buf[9] = byte(m >> 16)
	buf[10] = byte(m >> 8)
	buf[11] = byte(m)

	b := stats.TotalBytes
	buf[12] = byte(b >> 56)
	buf[13] = byte(b >> 48)
	buf[14] = byte(b >> 40)
	buf[15] = byte(b >> 32)
	buf[16] = byte(b >> 24)
	buf[17] = byte(b >> 16)
	buf[18] = byte(b >> 8)
	buf[19] = byte(b)

	s := stats.TotalSubscribers
	buf[20] = byte(s >> 24)
	buf[21] = byte(s >> 16)
	buf[22] = byte(s >> 8)
	buf[23] = byte(s)

	return buf[:24]
}