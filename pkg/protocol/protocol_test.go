package protocol

import (
	"bytes"
	"testing"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

func TestFrameWriteRead(t *testing.T) {
	f := NewFrame(CmdPublish, []byte("test payload"))

	var buf bytes.Buffer
	if err := WriteFrame(&buf, f); err != nil {
		t.Fatal(err)
	}

	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatal(err)
	}

	if got.Command != CmdPublish {
		t.Fatalf("expected CmdPublish, got %s", got.Command)
	}
	if string(got.Payload) != "test payload" {
		t.Fatalf("payload mismatch: %s", got.Payload)
	}
}

func TestFrameEmptyPayload(t *testing.T) {
	f := NewFrame(CmdPing, nil)

	var buf bytes.Buffer
	WriteFrame(&buf, f)

	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if got.Command != CmdPing {
		t.Fatalf("expected CmdPing, got %s", got.Command)
	}
	if len(got.Payload) != 0 {
		t.Fatalf("expected empty payload, got %d bytes", len(got.Payload))
	}
}

func TestFrameFlags(t *testing.T) {
	f := NewFrameWithFlags(CmdPublish, FlagBatch|FlagCompressed, []byte("data"))

	if !f.HasFlag(FlagBatch) {
		t.Fatal("expected FlagBatch")
	}
	if !f.HasFlag(FlagCompressed) {
		t.Fatal("expected FlagCompressed")
	}
	if f.HasFlag(FlagAck) {
		t.Fatal("should not have FlagAck")
	}

	var buf bytes.Buffer
	WriteFrame(&buf, f)
	got, _ := ReadFrame(&buf)

	if !got.HasFlag(FlagBatch) || !got.HasFlag(FlagCompressed) {
		t.Fatal("flags not preserved through write/read")
	}
}

func TestFrameChecksumCorruption(t *testing.T) {
	f := NewFrame(CmdPublish, []byte("important data"))
	var buf bytes.Buffer
	WriteFrame(&buf, f)

	data := buf.Bytes()
	data[len(data)-1] ^= 0xFF

	_, err := ReadFrame(bytes.NewReader(data))
	if err != ErrChecksumFailed {
		t.Fatalf("expected ErrChecksumFailed, got %v", err)
	}
}

func TestFrameInvalidMagic(t *testing.T) {
	data := make([]byte, frameHeaderLen)
	data[0] = 0x00

	_, err := ReadFrame(bytes.NewReader(data))
	if err != ErrInvalidMagic {
		t.Fatalf("expected ErrInvalidMagic, got %v", err)
	}
}

func TestFrameSize(t *testing.T) {
	f := NewFrame(CmdPublish, []byte("12345"))
	if f.Size() != frameHeaderLen+5 {
		t.Fatalf("expected %d, got %d", frameHeaderLen+5, f.Size())
	}
}

func TestMultipleFrames(t *testing.T) {
	var buf bytes.Buffer
	cmds := []CommandType{CmdPing, CmdPublish, CmdSubscribe, CmdAck, CmdPong}

	for _, cmd := range cmds {
		WriteFrame(&buf, NewFrame(cmd, []byte(cmd.String())))
	}

	for _, cmd := range cmds {
		got, err := ReadFrame(&buf)
		if err != nil {
			t.Fatal(err)
		}
		if got.Command != cmd {
			t.Fatalf("expected %s, got %s", cmd, got.Command)
		}
	}
}

func TestCommandTypeString(t *testing.T) {
	tests := []struct {
		cmd CommandType
		str string
	}{
		{CmdPublish, "PUBLISH"},
		{CmdSubscribe, "SUBSCRIBE"},
		{CmdPing, "PING"},
		{CmdPong, "PONG"},
		{CmdError, "ERROR"},
		{CmdOK, "OK"},
		{CommandType(255), "UNKNOWN"},
	}

	for _, tt := range tests {
		if tt.cmd.String() != tt.str {
			t.Errorf("%d.String() = %s, want %s", tt.cmd, tt.cmd.String(), tt.str)
		}
	}
}

func TestCommandClassification(t *testing.T) {
	if !CmdPublish.IsClientCommand() {
		t.Fatal("Publish should be client command")
	}
	if !CmdPong.IsServerResponse() {
		t.Fatal("Pong should be server response")
	}
	if CmdPing.IsServerResponse() {
		t.Fatal("Ping should not be server response")
	}
	if !CmdPublish.RequiresPayload() {
		t.Fatal("Publish should require payload")
	}
	if CmdPing.RequiresPayload() {
		t.Fatal("Ping should not require payload")
	}
}

func TestCodecPublishRoundTrip(t *testing.T) {
	msg := message.New("orders.created", []byte(`{"id": 42, "total": 99.99}`))
	msg.Priority = message.PriorityHigh
	msg.SetHeader("content-type", "application/json")
	msg.SetHeader("trace-id", "abc123")

	encoded := EncodePublish(msg)
	decoded, err := DecodePublish(encoded)
	if err != nil {
		t.Fatal(err)
	}

	if decoded.Topic != "orders.created" {
		t.Fatalf("topic: %s", decoded.Topic)
	}
	if string(decoded.Payload) != `{"id": 42, "total": 99.99}` {
		t.Fatalf("payload: %s", decoded.Payload)
	}
	if decoded.Priority != message.PriorityHigh {
		t.Fatalf("priority: %d", decoded.Priority)
	}
	if ct, _ := decoded.GetHeader("content-type"); ct != "application/json" {
		t.Fatalf("header: %s", ct)
	}
	if tid, _ := decoded.GetHeader("trace-id"); tid != "abc123" {
		t.Fatalf("header: %s", tid)
	}
}

func TestCodecPublishNoHeaders(t *testing.T) {
	msg := message.New("simple", []byte("data"))
	msg.Headers = make(map[string]string)

	encoded := EncodePublish(msg)
	decoded, err := DecodePublish(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.Headers) != 0 {
		t.Fatalf("expected 0 headers, got %d", len(decoded.Headers))
	}
}

func TestCodecSubscribeRoundTrip(t *testing.T) {
	encoded := EncodeSubscribe("events.user", "group-1")
	topic, group, err := DecodeSubscribe(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if topic != "events.user" {
		t.Fatalf("topic: %s", topic)
	}
	if group != "group-1" {
		t.Fatalf("group: %s", group)
	}
}

func TestCodecAckRoundTrip(t *testing.T) {
	msgID := "abcdef123456"
	encoded := EncodeAck(msgID)
	decoded, err := DecodeAck(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded != msgID {
		t.Fatalf("expected %s, got %s", msgID, decoded)
	}
}

func TestCodecErrorRoundTrip(t *testing.T) {
	encoded := EncodeError(404, "topic not found")
	code, msg, err := DecodeError(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if code != 404 {
		t.Fatalf("code: %d", code)
	}
	if msg != "topic not found" {
		t.Fatalf("msg: %s", msg)
	}
}

func TestCodecFetchRoundTrip(t *testing.T) {
	encoded := EncodeFetch("logs", 100, 5000)
	topic, max, timeout, err := DecodeFetch(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if topic != "logs" {
		t.Fatalf("topic: %s", topic)
	}
	if max != 100 {
		t.Fatalf("max: %d", max)
	}
	if timeout != 5000 {
		t.Fatalf("timeout: %d", timeout)
	}
}

func TestCodecTopicNameRoundTrip(t *testing.T) {
	encoded := EncodeTopicName("my.topic.v2")
	name, err := DecodeTopicName(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if name != "my.topic.v2" {
		t.Fatalf("expected my.topic.v2, got %s", name)
	}
}

func TestCodecPublishTimestamps(t *testing.T) {
	msg := message.New("ts-test", []byte("data"))
	msg.DeliverAt = time.Now().Add(10 * time.Minute)
	msg.ExpiresAt = time.Now().Add(24 * time.Hour)

	encoded := EncodePublish(msg)
	decoded, _ := DecodePublish(encoded)

	deliverDiff := decoded.DeliverAt.Sub(msg.DeliverAt)
	if deliverDiff < -time.Microsecond || deliverDiff > time.Microsecond {
		t.Fatalf("deliver time mismatch: %v", deliverDiff)
	}
}

// --- Commit 40: protocol codec round-trip tests for all message types ---

func TestPublishRoundTripWithAllHeaders(t *testing.T) {
	msg := message.New("complex.topic", []byte("complex-payload"))
	msg.Priority = message.PriorityCritical
	for i := 0; i < 10; i++ {
		msg.SetHeader("key-"+string(rune('a'+i)), "value-"+string(rune('A'+i)))
	}

	encoded := EncodePublish(msg)
	decoded, err := DecodePublish(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.Headers) != 10 {
		t.Fatalf("expected 10 headers, got %d", len(decoded.Headers))
	}
	for k, v := range msg.Headers {
		dv, ok := decoded.GetHeader(k)
		if !ok || dv != v {
			t.Fatalf("header %s: expected %s, got %s", k, v, dv)
		}
	}
}

func TestSubscribeEmptyGroup(t *testing.T) {
	encoded := EncodeSubscribe("topic-only", "")
	topic, group, err := DecodeSubscribe(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if topic != "topic-only" {
		t.Fatalf("topic: %s", topic)
	}
	if group != "" {
		t.Fatalf("expected empty group, got %s", group)
	}
}

func TestFetchRoundTripZeroTimeout(t *testing.T) {
	encoded := EncodeFetch("zero-timeout", 50, 0)
	topic, max, timeout, err := DecodeFetch(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if topic != "zero-timeout" || max != 50 || timeout != 0 {
		t.Fatalf("got topic=%s max=%d timeout=%d", topic, max, timeout)
	}
}

func TestErrorRoundTripLargeMessage(t *testing.T) {
	longMsg := string(make([]byte, 1000))
	encoded := EncodeError(500, longMsg)
	code, msg, err := DecodeError(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if code != 500 || len(msg) != 1000 {
		t.Fatalf("code=%d, msg len=%d", code, len(msg))
	}
}

func TestFrameWriteReadAllCommands(t *testing.T) {
	cmds := []CommandType{
		CmdPublish, CmdSubscribe, CmdUnsubscribe, CmdAck, CmdNack,
		CmdPing, CmdPong, CmdCreateTopic, CmdDeleteTopic, CmdListTopics,
		CmdJoinGroup, CmdLeaveGroup, CmdCommitOffset, CmdFetchMessages,
		CmdError, CmdOK, CmdHeartbeat, CmdStats,
	}

	for _, cmd := range cmds {
		var buf bytes.Buffer
		f := NewFrame(cmd, []byte("test"))
		if err := WriteFrame(&buf, f); err != nil {
			t.Fatalf("write %s: %v", cmd, err)
		}
		got, err := ReadFrame(&buf)
		if err != nil {
			t.Fatalf("read %s: %v", cmd, err)
		}
		if got.Command != cmd {
			t.Fatalf("expected %s, got %s", cmd, got.Command)
		}
	}
}

func TestTopicNameRoundTripEmpty(t *testing.T) {
	encoded := EncodeTopicName("")
	name, err := DecodeTopicName(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if name != "" {
		t.Fatalf("expected empty, got %s", name)
	}
}

func TestAckRoundTripLongID(t *testing.T) {
	longID := string(make([]byte, 256))
	encoded := EncodeAck(longID)
	decoded, err := DecodeAck(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 256 {
		t.Fatalf("expected 256 char ID, got %d", len(decoded))
	}
}

func TestFrameSetFlag(t *testing.T) {
	f := NewFrame(CmdPublish, []byte("data"))
	f.SetFlag(FlagCompressed)
	f.SetFlag(FlagBatch)

	if !f.HasFlag(FlagCompressed) || !f.HasFlag(FlagBatch) {
		t.Fatal("flags not set correctly")
	}
	if f.HasFlag(FlagError) {
		t.Fatal("should not have FlagError")
	}
}

func TestCodecDecodeShortPayload(t *testing.T) {
	_, err := DecodePublish([]byte{0, 1, 2})
	if err != ErrPayloadTooShort {
		t.Fatalf("expected ErrPayloadTooShort, got %v", err)
	}

	_, _, err = DecodeSubscribe([]byte{0, 1})
	if err != ErrPayloadTooShort {
		t.Fatalf("expected ErrPayloadTooShort, got %v", err)
	}

	_, err = DecodeAck([]byte{0, 1})
	if err != ErrPayloadTooShort {
		t.Fatalf("expected ErrPayloadTooShort, got %v", err)
	}

	_, _, err = DecodeError([]byte{0, 1})
	if err != ErrPayloadTooShort {
		t.Fatalf("expected ErrPayloadTooShort, got %v", err)
	}
}