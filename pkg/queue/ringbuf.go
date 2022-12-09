package queue

import (
	"errors"
	"sync"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

var (
	ErrBufferFull  = errors.New("ring buffer is full")
	ErrBufferEmpty = errors.New("ring buffer is empty")
)

type RingBuffer struct {
	mu       sync.RWMutex
	buf      []*message.Message
	size     int
	mask     int
	writePos uint64
	readPos  uint64
}

func NewRingBuffer(size int) *RingBuffer {
	size = nextPowerOf2(size)
	return &RingBuffer{
		buf:  make([]*message.Message, size),
		size: size,
		mask: size - 1,
	}
}

func (rb *RingBuffer) Write(msg *message.Message) error {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.writePos-rb.readPos >= uint64(rb.size) {
		return ErrBufferFull
	}

	idx := rb.writePos & uint64(rb.mask)
	rb.buf[idx] = msg
	rb.writePos++
	return nil
}

func (rb *RingBuffer) Read() (*message.Message, error) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.readPos == rb.writePos {
		return nil, ErrBufferEmpty
	}

	idx := rb.readPos & uint64(rb.mask)
	msg := rb.buf[idx]
	rb.buf[idx] = nil
	rb.readPos++
	return msg, nil
}

func (rb *RingBuffer) PeekAt(offset uint64) (*message.Message, error) {
	rb.mu.RLock()
	defer rb.mu.RUnlock()

	pos := rb.readPos + offset
	if pos >= rb.writePos {
		return nil, ErrBufferEmpty
	}

	idx := pos & uint64(rb.mask)
	return rb.buf[idx], nil
}

func (rb *RingBuffer) ReadBatch(max int) []*message.Message {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	available := int(rb.writePos - rb.readPos)
	if max > available {
		max = available
	}

	result := make([]*message.Message, max)
	for i := 0; i < max; i++ {
		idx := rb.readPos & uint64(rb.mask)
		result[i] = rb.buf[idx]
		rb.buf[idx] = nil
		rb.readPos++
	}
	return result
}

func (rb *RingBuffer) WriteBatch(msgs []*message.Message) (int, error) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	space := rb.size - int(rb.writePos-rb.readPos)
	written := 0

	for _, msg := range msgs {
		if written >= space {
			return written, ErrBufferFull
		}
		idx := rb.writePos & uint64(rb.mask)
		rb.buf[idx] = msg
		rb.writePos++
		written++
	}
	return written, nil
}

func (rb *RingBuffer) Len() int {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return int(rb.writePos - rb.readPos)
}

func (rb *RingBuffer) Cap() int {
	return rb.size
}

func (rb *RingBuffer) IsEmpty() bool {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.readPos == rb.writePos
}

func (rb *RingBuffer) IsFull() bool {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.writePos-rb.readPos >= uint64(rb.size)
}

func (rb *RingBuffer) Reset() {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	for i := range rb.buf {
		rb.buf[i] = nil
	}
	rb.readPos = 0
	rb.writePos = 0
}

func (rb *RingBuffer) WritePosition() uint64 {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.writePos
}

func (rb *RingBuffer) ReadPosition() uint64 {
	rb.mu.RLock()
	defer rb.mu.RUnlock()
	return rb.readPos
}

func nextPowerOf2(n int) int {
	if n <= 0 {
		return 1
	}
	n--
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	n++
	return n
}