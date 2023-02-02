package message

import (
	"errors"
	"strings"
	"time"
)

var (
	ErrEmptyTopic      = errors.New("topic name is empty")
	ErrTopicTooLong    = errors.New("topic name exceeds maximum length")
	ErrTopicInvalid    = errors.New("topic name contains invalid characters")
	ErrPayloadTooLarge = errors.New("payload exceeds maximum size")
	ErrPayloadEmpty    = errors.New("payload is empty")
	ErrTooManyHeaders  = errors.New("too many message headers")
	ErrHeaderKeyEmpty  = errors.New("header key is empty")
	ErrHeaderTooLarge  = errors.New("header value exceeds maximum size")
	ErrMessageExpired  = errors.New("message is already expired")
	ErrInvalidPriority = errors.New("invalid priority level")
	ErrDeliverInPast   = errors.New("deliver-at time is in the past")
)

const (
	MaxTopicLength   = 255
	MaxPayloadSize   = 16 << 20 // 16 MB
	MaxHeaders       = 64
	MaxHeaderKeyLen  = 128
	MaxHeaderValLen  = 4096
	ValidTopicChars  = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_/"
)

// Validator enforces message constraints.
type Validator struct {
	MaxPayloadSize int
	MaxTopicLen    int
	MaxHeaders     int
	AllowEmpty     bool
	StrictTiming   bool
}

// DefaultValidator returns a validator with default constraints.
func DefaultValidator() *Validator {
	return &Validator{
		MaxPayloadSize: MaxPayloadSize,
		MaxTopicLen:    MaxTopicLength,
		MaxHeaders:     MaxHeaders,
		AllowEmpty:     false,
		StrictTiming:   false,
	}
}

// Validate checks a message against all constraints.
func (v *Validator) Validate(msg *Message) error {
	if err := v.ValidateTopic(msg.Topic); err != nil {
		return err
	}

	if err := v.ValidatePayload(msg.Payload); err != nil {
		return err
	}

	if err := v.ValidateHeaders(msg.Headers); err != nil {
		return err
	}

	if msg.Priority > PriorityCritical {
		return ErrInvalidPriority
	}

	if v.StrictTiming && !msg.ExpiresAt.IsZero() && msg.ExpiresAt.Before(time.Now()) {
		return ErrMessageExpired
	}

	return nil
}

// ValidateTopic checks topic name constraints.
func (v *Validator) ValidateTopic(topic string) error {
	if topic == "" {
		return ErrEmptyTopic
	}
	if len(topic) > v.MaxTopicLen {
		return ErrTopicTooLong
	}
	for _, c := range topic {
		if !strings.ContainsRune(ValidTopicChars, c) {
			return ErrTopicInvalid
		}
	}
	return nil
}

// ValidatePayload checks payload size constraints.
func (v *Validator) ValidatePayload(payload []byte) error {
	if !v.AllowEmpty && len(payload) == 0 {
		return ErrPayloadEmpty
	}
	if len(payload) > v.MaxPayloadSize {
		return ErrPayloadTooLarge
	}
	return nil
}

// ValidateHeaders checks header constraints.
func (v *Validator) ValidateHeaders(headers map[string]string) error {
	if len(headers) > v.MaxHeaders {
		return ErrTooManyHeaders
	}
	for k, val := range headers {
		if k == "" {
			return ErrHeaderKeyEmpty
		}
		if len(k) > MaxHeaderKeyLen {
			return ErrHeaderTooLarge
		}
		if len(val) > MaxHeaderValLen {
			return ErrHeaderTooLarge
		}
	}
	return nil
}

// ValidateTopicName is a standalone topic name check.
func ValidateTopicName(topic string) error {
	return DefaultValidator().ValidateTopic(topic)
}

// QuickValidate performs fast validation of a message.
func QuickValidate(msg *Message) error {
	if msg.Topic == "" {
		return ErrEmptyTopic
	}
	if len(msg.Payload) == 0 {
		return ErrPayloadEmpty
	}
	if len(msg.Payload) > MaxPayloadSize {
		return ErrPayloadTooLarge
	}
	return nil
}