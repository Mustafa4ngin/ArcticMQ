package queue

import (
	"sync"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

type PriorityQueue struct {
	mu      sync.RWMutex
	heap    []*message.Message
	idxMap  map[string]int
	maxSz   int
}

func NewPriority(maxSize int) *PriorityQueue {
	if maxSize < 16 {
		maxSize = 16
	}
	return &PriorityQueue{
		heap:   make([]*message.Message, 0, 16),
		idxMap: make(map[string]int, 16),
		maxSz:  maxSize,
	}
}

func (pq *PriorityQueue) Enqueue(msg *message.Message) bool {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	if len(pq.heap) >= pq.maxSz {
		return false
	}

	pq.heap = append(pq.heap, msg)
	idx := len(pq.heap) - 1
	pq.idxMap[msg.ID] = idx
	pq.siftUp(idx)
	return true
}

func (pq *PriorityQueue) Dequeue() *message.Message {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	if len(pq.heap) == 0 {
		return nil
	}

	msg := pq.heap[0]
	delete(pq.idxMap, msg.ID)
	last := len(pq.heap) - 1
	if last > 0 {
		pq.heap[0] = pq.heap[last]
		pq.idxMap[pq.heap[0].ID] = 0
	}
	pq.heap[last] = nil
	pq.heap = pq.heap[:last]

	if len(pq.heap) > 0 {
		pq.siftDown(0)
	}
	return msg
}

func (pq *PriorityQueue) Peek() *message.Message {
	pq.mu.RLock()
	defer pq.mu.RUnlock()

	if len(pq.heap) == 0 {
		return nil
	}
	return pq.heap[0]
}

func (pq *PriorityQueue) Len() int {
	pq.mu.RLock()
	defer pq.mu.RUnlock()
	return len(pq.heap)
}

func (pq *PriorityQueue) IsEmpty() bool {
	pq.mu.RLock()
	defer pq.mu.RUnlock()
	return len(pq.heap) == 0
}

func (pq *PriorityQueue) Remove(id string) bool {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	idx, ok := pq.idxMap[id]
	if !ok {
		return false
	}
	delete(pq.idxMap, id)

	last := len(pq.heap) - 1
	if idx != last {
		pq.heap[idx] = pq.heap[last]
		pq.idxMap[pq.heap[idx].ID] = idx
		pq.heap[last] = nil
		pq.heap = pq.heap[:last]
		pq.siftDown(idx)
		pq.siftUp(idx)
	} else {
		pq.heap[last] = nil
		pq.heap = pq.heap[:last]
	}
	return true
}

func (pq *PriorityQueue) Clear() {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	pq.heap = pq.heap[:0]
	pq.idxMap = make(map[string]int, 16)
}

func (pq *PriorityQueue) DrainByPriority(minPrio message.Priority, limit int) []*message.Message {
	pq.mu.Lock()
	defer pq.mu.Unlock()

	var result []*message.Message
	var remaining []*message.Message

	for _, m := range pq.heap {
		if m.Priority >= minPrio && len(result) < limit {
			delete(pq.idxMap, m.ID)
			result = append(result, m)
		} else {
			remaining = append(remaining, m)
		}
	}

	pq.heap = remaining
	for i, m := range pq.heap {
		pq.idxMap[m.ID] = i
	}
	for i := len(pq.heap)/2 - 1; i >= 0; i-- {
		pq.siftDown(i)
	}
	return result
}

// higher priority = extracted first (max-heap on Priority, tie-break on CreatedAt)
func (pq *PriorityQueue) less(i, j int) bool {
	if pq.heap[i].Priority != pq.heap[j].Priority {
		return pq.heap[i].Priority > pq.heap[j].Priority
	}
	return pq.heap[i].CreatedAt.Before(pq.heap[j].CreatedAt)
}

func (pq *PriorityQueue) swap(i, j int) {
	pq.heap[i], pq.heap[j] = pq.heap[j], pq.heap[i]
	pq.idxMap[pq.heap[i].ID] = i
	pq.idxMap[pq.heap[j].ID] = j
}

func (pq *PriorityQueue) siftUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if pq.less(i, parent) {
			pq.swap(i, parent)
			i = parent
		} else {
			break
		}
	}
}

func (pq *PriorityQueue) siftDown(i int) {
	n := len(pq.heap)
	for {
		smallest := i
		left := 2*i + 1
		right := 2*i + 2

		if left < n && pq.less(left, smallest) {
			smallest = left
		}
		if right < n && pq.less(right, smallest) {
			smallest = right
		}
		if smallest == i {
			break
		}
		pq.swap(i, smallest)
		i = smallest
	}
}