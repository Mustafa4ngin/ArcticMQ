package protocol

import (
	"encoding/binary"
	"errors"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

var (
	ErrInvalidPayload = errors.New("invalid payload format")
	ErrPayloadTooShort = errors.New("payload too short for decoding")
)

func EncodePublish(msg *message.Message) []byte {
	topicLen := len(msg.Topic)
	payloadLen := len(msg.Payload)
	headerCount := len(msg.Headers)

	size := 4 + topicLen + 4 + payloadLen + 1 + 8 + 8 + 4
	for k, v := range msg.Headers {
		size += 4 + len(k) + 4 + len(v)
	}

	buf := make([]byte, size)
	offset := 0

	binary.BigEndian.PutUint32(buf[offset:], uint32(topicLen))
	offset += 4
	copy(buf[offset:], msg.Topic)
	offset += topicLen

	binary.BigEndian.PutUint32(buf[offset:], uint32(payloadLen))
	offset += 4
	copy(buf[offset:], msg.Payload)
	offset += payloadLen

	buf[offset] = byte(msg.Priority)
	offset++

	binary.BigEndian.PutUint64(buf[offset:], uint64(msg.DeliverAt.UnixNano()))
	offset += 8

	binary.BigEndian.PutUint64(buf[offset:], uint64(msg.ExpiresAt.UnixNano()))
	offset += 8

	binary.BigEndian.PutUint32(buf[offset:], uint32(headerCount))
	offset += 4

	for k, v := range msg.Headers {
		binary.BigEndian.PutUint32(buf[offset:], uint32(len(k)))
		offset += 4
		copy(buf[offset:], k)
		offset += len(k)
		binary.BigEndian.PutUint32(buf[offset:], uint32(len(v)))
		offset += 4
		copy(buf[offset:], v)
		offset += len(v)
	}

	return buf[:offset]
}

func DecodePublish(data []byte) (*message.Message, error) {
	if len(data) < 12 {
		return nil, ErrPayloadTooShort
	}

	offset := 0

	topicLen := int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4
	if offset+topicLen > len(data) {
		return nil, ErrPayloadTooShort
	}
	topic := string(data[offset : offset+topicLen])
	offset += topicLen

	if offset+4 > len(data) {
		return nil, ErrPayloadTooShort
	}
	payloadLen := int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4
	if offset+payloadLen > len(data) {
		return nil, ErrPayloadTooShort
	}
	payload := make([]byte, payloadLen)
	copy(payload, data[offset:offset+payloadLen])
	offset += payloadLen

	if offset+17 > len(data) {
		return nil, ErrPayloadTooShort
	}

	priority := message.Priority(data[offset])
	offset++

	deliverAt := time.Unix(0, int64(binary.BigEndian.Uint64(data[offset:])))
	offset += 8

	expiresAt := time.Unix(0, int64(binary.BigEndian.Uint64(data[offset:])))
	offset += 8

	headerCount := int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4

	headers := make(map[string]string, headerCount)
	for i := 0; i < headerCount; i++ {
		if offset+4 > len(data) {
			return nil, ErrPayloadTooShort
		}
		kLen := int(binary.BigEndian.Uint32(data[offset:]))
		offset += 4
		if offset+kLen > len(data) {
			return nil, ErrPayloadTooShort
		}
		key := string(data[offset : offset+kLen])
		offset += kLen

		if offset+4 > len(data) {
			return nil, ErrPayloadTooShort
		}
		vLen := int(binary.BigEndian.Uint32(data[offset:]))
		offset += 4
		if offset+vLen > len(data) {
			return nil, ErrPayloadTooShort
		}
		val := string(data[offset : offset+vLen])
		offset += vLen

		headers[key] = val
	}

	msg := &message.Message{
		ID:          message.GenerateID(),
		Topic:       topic,
		Payload:     payload,
		Headers:     headers,
		Priority:    priority,
		CreatedAt:   time.Now(),
		DeliverAt:   deliverAt,
		ExpiresAt:   expiresAt,
		MaxAttempts: 3,
		Status:      message.StatusPending,
	}
	return msg, nil
}

func EncodeSubscribe(topic, groupID string) []byte {
	buf := make([]byte, 4+len(topic)+4+len(groupID))
	offset := 0
	binary.BigEndian.PutUint32(buf[offset:], uint32(len(topic)))
	offset += 4
	copy(buf[offset:], topic)
	offset += len(topic)
	binary.BigEndian.PutUint32(buf[offset:], uint32(len(groupID)))
	offset += 4
	copy(buf[offset:], groupID)
	return buf
}

func DecodeSubscribe(data []byte) (topic, groupID string, err error) {
	if len(data) < 8 {
		return "", "", ErrPayloadTooShort
	}

	offset := 0
	topicLen := int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4
	if offset+topicLen+4 > len(data) {
		return "", "", ErrPayloadTooShort
	}
	topic = string(data[offset : offset+topicLen])
	offset += topicLen

	groupLen := int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4
	if offset+groupLen > len(data) {
		return "", "", ErrPayloadTooShort
	}
	groupID = string(data[offset : offset+groupLen])
	return topic, groupID, nil
}

func EncodeAck(messageID string) []byte {
	buf := make([]byte, 4+len(messageID))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(messageID)))
	copy(buf[4:], messageID)
	return buf
}

func DecodeAck(data []byte) (string, error) {
	if len(data) < 4 {
		return "", ErrPayloadTooShort
	}
	idLen := int(binary.BigEndian.Uint32(data[0:4]))
	if 4+idLen > len(data) {
		return "", ErrPayloadTooShort
	}
	return string(data[4 : 4+idLen]), nil
}

func EncodeError(code uint32, msg string) []byte {
	buf := make([]byte, 4+4+len(msg))
	binary.BigEndian.PutUint32(buf[0:4], code)
	binary.BigEndian.PutUint32(buf[4:8], uint32(len(msg)))
	copy(buf[8:], msg)
	return buf
}

func DecodeError(data []byte) (code uint32, msg string, err error) {
	if len(data) < 8 {
		return 0, "", ErrPayloadTooShort
	}
	code = binary.BigEndian.Uint32(data[0:4])
	msgLen := int(binary.BigEndian.Uint32(data[4:8]))
	if 8+msgLen > len(data) {
		return 0, "", ErrPayloadTooShort
	}
	msg = string(data[8 : 8+msgLen])
	return code, msg, nil
}

func EncodeFetch(topic string, maxMessages int, timeoutMs int64) []byte {
	buf := make([]byte, 4+len(topic)+4+8)
	offset := 0
	binary.BigEndian.PutUint32(buf[offset:], uint32(len(topic)))
	offset += 4
	copy(buf[offset:], topic)
	offset += len(topic)
	binary.BigEndian.PutUint32(buf[offset:], uint32(maxMessages))
	offset += 4
	binary.BigEndian.PutUint64(buf[offset:], uint64(timeoutMs))
	return buf
}

func DecodeFetch(data []byte) (topic string, maxMessages int, timeoutMs int64, err error) {
	if len(data) < 16 {
		return "", 0, 0, ErrPayloadTooShort
	}

	offset := 0
	topicLen := int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4
	if offset+topicLen+12 > len(data) {
		return "", 0, 0, ErrPayloadTooShort
	}
	topic = string(data[offset : offset+topicLen])
	offset += topicLen
	maxMessages = int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4
	timeoutMs = int64(binary.BigEndian.Uint64(data[offset:]))
	return topic, maxMessages, timeoutMs, nil
}

func EncodeTopicName(name string) []byte {
	buf := make([]byte, 4+len(name))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(name)))
	copy(buf[4:], name)
	return buf
}

func DecodeTopicName(data []byte) (string, error) {
	if len(data) < 4 {
		return "", ErrPayloadTooShort
	}
	nameLen := int(binary.BigEndian.Uint32(data[0:4]))
	if 4+nameLen > len(data) {
		return "", ErrPayloadTooShort
	}
	return string(data[4 : 4+nameLen]), nil
}