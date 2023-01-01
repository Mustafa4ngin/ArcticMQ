package queue

import (
	"sort"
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
	mu         sync.Mutex
	wheel      [wheelSize]wheelSlot
	overflow   []*message.Message
	cursor     int
	epoch      time.Time
	ticks      uint64
	totalCount int
	readyCh    chan struct{}
	stopCh     chan struct{}
	stopped    bool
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

	dq.totalCount++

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
		dq.insertOverflowSorted(msg)
	}
}

func (dq *DelayQueue) insertOverflowSorted(msg *message.Message) {
	pos := sort.Search(len(dq.overflow), func(i int) bool {
		return dq.overflow[i].DeliverAt.After(msg.DeliverAt)
	})
	dq.overflow = append(dq.overflow, nil)
	copy(dq.overflow[pos+1:], dq.overflow[pos:])
	dq.overflow[pos] = msg
}

func (dq *DelayQueue) Advance() []*message.Message {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	dq.cursor = (dq.cursor + 1) % wheelSize
	dq.ticks++

	slot := &dq.wheel[dq.cursor]
	msgs := slot.msgs
	slot.msgs = nil

	now := time.Now()
	var actuallyReady []*message.Message

	for _, m := range msgs {
		if !m.DeliverAt.After(now) {
			actuallyReady = append(actuallyReady, m)
		} else {
			slot.msgs = append(slot.msgs, m)
		}
	}

	dq.totalCount -= len(actuallyReady)
	dq.promoteOverflow(now)

	return actuallyReady
}

func (dq *DelayQueue) promoteOverflow(now time.Time) {
	cutoff := 0
	for i, m := range dq.overflow {
		delay := m.DeliverAt.Sub(now)
		if delay > time.Duration(wheelSize)*tickDuration {
			cutoff = i
			break
		}

		ticksFromNow := uint64(delay / tickDuration)
		if delay <= 0 {
			dq.wheel[dq.cursor].msgs = append(dq.wheel[dq.cursor].msgs, m)
		} else {
			slotIdx := (dq.cursor + int(ticksFromNow)) % wheelSize
			dq.wheel[slotIdx].msgs = append(dq.wheel[slotIdx].msgs, m)
		}
		cutoff = i + 1
	}
	if cutoff > 0 {
		dq.overflow = dq.overflow[cutoff:]
	}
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
	return dq.totalCount
}

func (dq *DelayQueue) Cancel(id string) bool {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	for i := 0; i < wheelSize; i++ {
		for j, m := range dq.wheel[i].msgs {
			if m.ID == id {
				dq.wheel[i].msgs = append(dq.wheel[i].msgs[:j], dq.wheel[i].msgs[j+1:]...)
				dq.totalCount--
				return true
			}
		}
	}

	for j, m := range dq.overflow {
		if m.ID == id {
			dq.overflow = append(dq.overflow[:j], dq.overflow[j+1:]...)
			dq.totalCount--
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
	dq.totalCount = 0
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