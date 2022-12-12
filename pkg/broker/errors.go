package broker

import "errors"

var (
	ErrPartitionOutOfRange = errors.New("partition index out of range")
	ErrSubscriberNotFound  = errors.New("subscriber not found")
	ErrEmptyPayload        = errors.New("message payload is empty")
)