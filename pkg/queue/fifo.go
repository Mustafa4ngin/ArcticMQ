package queue

import (
	"sync"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

type FIFOQueue struct {
	mu       sync.RWMutex
	items    []*message.Message
	head     int
	tail     int
	count    int
	capacity int
}

func NewFIFO(capacity int) *FIFOQueue {
	if capacity < 16 {
		capacity = 16
	}
	return &FIFOQueue{
		items:    make([]*message.Message, capacity),
		capacity: capacity,
	}
}

func (q *FIFOQueue) Enqueue(msg *message.Message) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.count == q.capacity {
		q.grow()
	}

	q.items[q.tail] = msg
	q.tail = (q.tail + 1) % q.capacity
	q.count++
	return true
}

func (q *FIFOQueue) Dequeue() *message.Message {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.count == 0 {
		return nil
	}

	msg := q.items[q.head]
	q.items[q.head] = nil
	q.head = (q.head + 1) % q.capacity
	q.count--
	return msg
}

func (q *FIFOQueue) Peek() *message.Message {
	q.mu.RLock()
	defer q.mu.RUnlock()

	if q.count == 0 {
		return nil
	}
	return q.items[q.head]
}

func (q *FIFOQueue) Len() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.count
}

func (q *FIFOQueue) Cap() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.capacity
}

func (q *FIFOQueue) IsEmpty() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.count == 0
}

func (q *FIFOQueue) IsFull() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.count == q.capacity
}

func (q *FIFOQueue) Clear() {
	q.mu.Lock()
	defer q.mu.Unlock()

	for i := range q.items {
		q.items[i] = nil
	}
	q.head = 0
	q.tail = 0
	q.count = 0
}

func (q *FIFOQueue) Drain(limit int) []*message.Message {
	q.mu.Lock()
	defer q.mu.Unlock()

	if limit <= 0 || limit > q.count {
		limit = q.count
	}

	result := make([]*message.Message, 0, limit)
	for i := 0; i < limit; i++ {
		msg := q.items[q.head]
		q.items[q.head] = nil
		q.head = (q.head + 1) % q.capacity
		q.count--
		result = append(result, msg)
	}
	return result
}

func (q *FIFOQueue) grow() {
	newCap := q.capacity * 2
	newItems := make([]*message.Message, newCap)

	for i := 0; i < q.count; i++ {
		newItems[i] = q.items[(q.head+i)%q.capacity]
	}

	q.items = newItems
	q.head = 0
	q.tail = q.count
	q.capacity = newCap
}