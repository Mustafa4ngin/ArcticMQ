package queue

import (
	"sync"
	"time"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

const (
	wheelSize     = 256
	tickDuration  = 10 * time.Millisecond
)

type wheelSlot struct {
	msgs []*message.Message
}

type DelayQueue struct {
	mu        sync.Mutex
	wheel     [wheelSize]wheelSlot
	overflow  []*message.Message
	cursor    int
	epoch     time.Time
	ticks     uint64
	readyCh   chan struct{}
	stopCh    chan struct{}
	stopped   bool
}

func NewDelay() *DelayQueue {
	dq := &DelayQueue{
		epoch:   time.Now(),
		readyCh: make(chan struct{}, 1),
		stopCh:  make(chan struct{}),
	}
	return dq
}

func (dq *DelayQueue) Schedule(msg *message.Message) {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	delay := time.Until(msg.DeliverAt)
	if delay <= 0 {
		dq.wheel[dq.cursor].msgs = append(dq.wheel[dq.cursor].msgs, msg)
		dq.signalReady()
		return
	}

	ticksFromNow := uint64(delay / tickDuration)
	if ticksFromNow == 0 {
		ticksFromNow = 1
	}

	if ticksFromNow < wheelSize {
		slot := (dq.cursor + int(ticksFromNow)) % wheelSize
		dq.wheel[slot].msgs = append(dq.wheel[slot].msgs, msg)
	} else {
		dq.overflow = append(dq.overflow, msg)
	}
}

func (dq *DelayQueue) Advance() []*message.Message {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	dq.cursor = (dq.cursor + 1) % wheelSize
	dq.ticks++

	slot := &dq.wheel[dq.cursor]
	ready := slot.msgs
	slot.msgs = nil

	now := time.Now()
	var stillPending []*message.Message
	for _, m := range ready {
		if m.DeliverAt.After(now) {
			stillPending = append(stillPending, m)
		}
	}

	var actuallyReady []*message.Message
	for _, m := range ready {
		if !m.DeliverAt.After(now) {
			actuallyReady = append(actuallyReady, m)
		}
	}

	if len(stillPending) > 0 {
		slot.msgs = append(slot.msgs, stillPending...)
	}

	dq.promoteOverflow()

	return actuallyReady
}

func (dq *DelayQueue) promoteOverflow() {
	now := time.Now()
	var remaining []*message.Message

	for _, m := range dq.overflow {
		delay := m.DeliverAt.Sub(now)
		ticksFromNow := uint64(delay / tickDuration)

		if delay <= 0 {
			slot := &dq.wheel[dq.cursor]
			slot.msgs = append(slot.msgs, m)
		} else if ticksFromNow < wheelSize {
			slotIdx := (dq.cursor + int(ticksFromNow)) % wheelSize
			dq.wheel[slotIdx].msgs = append(dq.wheel[slotIdx].msgs, m)
		} else {
			remaining = append(remaining, m)
		}
	}
	dq.overflow = remaining
}

func (dq *DelayQueue) PollReady() []*message.Message {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	now := time.Now()
	var ready []*message.Message

	slot := &dq.wheel[dq.cursor]
	var keep []*message.Message
	for _, m := range slot.msgs {
		if !m.DeliverAt.After(now) {
			ready = append(ready, m)
		} else {
			keep = append(keep, m)
		}
	}
	slot.msgs = keep

	return ready
}

func (dq *DelayQueue) Len() int {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	total := len(dq.overflow)
	for i := 0; i < wheelSize; i++ {
		total += len(dq.wheel[i].msgs)
	}
	return total
}

func (dq *DelayQueue) Cancel(id string) bool {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	for i := 0; i < wheelSize; i++ {
		for j, m := range dq.wheel[i].msgs {
			if m.ID == id {
				dq.wheel[i].msgs = append(dq.wheel[i].msgs[:j], dq.wheel[i].msgs[j+1:]...)
				return true
			}
		}
	}

	for j, m := range dq.overflow {
		if m.ID == id {
			dq.overflow = append(dq.overflow[:j], dq.overflow[j+1:]...)
			return true
		}
	}
	return false
}

func (dq *DelayQueue) Clear() {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	for i := 0; i < wheelSize; i++ {
		dq.wheel[i].msgs = nil
	}
	dq.overflow = nil
}

func (dq *DelayQueue) Stop() {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	if !dq.stopped {
		dq.stopped = true
		close(dq.stopCh)
	}
}

func (dq *DelayQueue) signalReady() {
	select {
	case dq.readyCh <- struct{}{}:
	default:
	}
}