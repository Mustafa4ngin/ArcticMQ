package message

import (
	"strings"
	"testing"
	"time"
)

func TestValidatorValidTopic(t *testing.T) {
	v := DefaultValidator()
	if err := v.ValidateTopic("orders.new"); err != nil {
		t.Errorf("valid topic should pass: %v", err)
	}
	if err := v.ValidateTopic("a/b/c"); err != nil {
		t.Errorf("valid topic with slashes should pass: %v", err)
	}
	if err := v.ValidateTopic("my-topic_v2.3"); err != nil {
		t.Errorf("valid topic with special chars should pass: %v", err)
	}
}

func TestValidatorEmptyTopic(t *testing.T) {
	v := DefaultValidator()
	if err := v.ValidateTopic(""); err != ErrEmptyTopic {
		t.Errorf("expected ErrEmptyTopic, got %v", err)
	}
}

func TestValidatorTopicTooLong(t *testing.T) {
	v := DefaultValidator()
	long := strings.Repeat("a", 256)
	if err := v.ValidateTopic(long); err != ErrTopicTooLong {
		t.Errorf("expected ErrTopicTooLong, got %v", err)
	}
}

func TestValidatorTopicInvalidChars(t *testing.T) {
	v := DefaultValidator()
	if err := v.ValidateTopic("topic with spaces"); err != ErrTopicInvalid {
		t.Errorf("expected ErrTopicInvalid for spaces, got %v", err)
	}
	if err := v.ValidateTopic("topic@special!"); err != ErrTopicInvalid {
		t.Errorf("expected ErrTopicInvalid for special chars, got %v", err)
	}
}

func TestValidatorPayloadEmpty(t *testing.T) {
	v := DefaultValidator()
	if err := v.ValidatePayload(nil); err != ErrPayloadEmpty {
		t.Errorf("expected ErrPayloadEmpty for nil, got %v", err)
	}
	if err := v.ValidatePayload([]byte{}); err != ErrPayloadEmpty {
		t.Errorf("expected ErrPayloadEmpty for empty, got %v", err)
	}
}

func TestValidatorPayloadAllowEmpty(t *testing.T) {
	v := DefaultValidator()
	v.AllowEmpty = true
	if err := v.ValidatePayload(nil); err != nil {
		t.Errorf("AllowEmpty should pass nil: %v", err)
	}
}

func TestValidatorPayloadTooLarge(t *testing.T) {
	v := DefaultValidator()
	v.MaxPayloadSize = 100
	big := make([]byte, 101)
	if err := v.ValidatePayload(big); err != ErrPayloadTooLarge {
		t.Errorf("expected ErrPayloadTooLarge, got %v", err)
	}
}

func TestValidatorHeaders(t *testing.T) {
	v := DefaultValidator()
	headers := map[string]string{"key1": "val1", "key2": "val2"}
	if err := v.ValidateHeaders(headers); err != nil {
		t.Errorf("valid headers should pass: %v", err)
	}
}

func TestValidatorTooManyHeaders(t *testing.T) {
	v := DefaultValidator()
	v.MaxHeaders = 2
	headers := map[string]string{"a": "1", "b": "2", "c": "3"}
	if err := v.ValidateHeaders(headers); err != ErrTooManyHeaders {
		t.Errorf("expected ErrTooManyHeaders, got %v", err)
	}
}

func TestValidatorEmptyHeaderKey(t *testing.T) {
	v := DefaultValidator()
	headers := map[string]string{"": "value"}
	if err := v.ValidateHeaders(headers); err != ErrHeaderKeyEmpty {
		t.Errorf("expected ErrHeaderKeyEmpty, got %v", err)
	}
}

func TestValidateFullMessage(t *testing.T) {
	v := DefaultValidator()
	msg := New("test-topic", []byte("hello"))
	if err := v.Validate(msg); err != nil {
		t.Errorf("valid message should pass: %v", err)
	}
}

func TestValidateInvalidPriority(t *testing.T) {
	v := DefaultValidator()
	msg := New("test", []byte("data"))
	msg.Priority = Priority(99)
	if err := v.Validate(msg); err != ErrInvalidPriority {
		t.Errorf("expected ErrInvalidPriority, got %v", err)
	}
}

func TestValidateExpiredMessage(t *testing.T) {
	v := DefaultValidator()
	v.StrictTiming = true
	msg := New("test", []byte("data"))
	msg.ExpiresAt = time.Now().Add(-time.Hour)
	if err := v.Validate(msg); err != ErrMessageExpired {
		t.Errorf("expected ErrMessageExpired, got %v", err)
	}
}

func TestQuickValidate(t *testing.T) {
	msg := New("topic", []byte("payload"))
	if err := QuickValidate(msg); err != nil {
		t.Errorf("valid message should pass QuickValidate: %v", err)
	}

	bad := New("", []byte("data"))
	if err := QuickValidate(bad); err != ErrEmptyTopic {
		t.Errorf("expected ErrEmptyTopic from QuickValidate, got %v", err)
	}
}

func TestValidateTopicName(t *testing.T) {
	if err := ValidateTopicName("valid.topic"); err != nil {
		t.Errorf("valid topic should pass: %v", err)
	}
	if err := ValidateTopicName(""); err != ErrEmptyTopic {
		t.Errorf("expected ErrEmptyTopic, got %v", err)
	}
}