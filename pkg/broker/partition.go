package broker

import (
	"sync"
	"sync/atomic"
	"time"
)

// PartitionBalancer tracks per-partition load and detects hot spots.
type PartitionBalancer struct {
	mu          sync.RWMutex
	stats       map[string]*TopicPartitionStats
	hotThreshold float64
}

// TopicPartitionStats tracks load stats per topic.
type TopicPartitionStats struct {
	TopicName  string
	Partitions []PartitionLoad
}

// PartitionLoad tracks load on a single partition.
type PartitionLoad struct {
	PartitionID    int
	MessageCount   uint64
	ByteCount      uint64
	LastWrite      time.Time
	AvgWriteRate   float64 // messages per second
	windowStart    time.Time
	windowCount    uint64
}

// NewPartitionBalancer creates a partition balancer.
func NewPartitionBalancer(hotThreshold float64) *PartitionBalancer {
	if hotThreshold <= 0 {
		hotThreshold = 2.0 // 2x average = hot
	}
	return &PartitionBalancer{
		stats:        make(map[string]*TopicPartitionStats),
		hotThreshold: hotThreshold,
	}
}

// RecordWrite records a write operation to a partition.
func (pb *PartitionBalancer) RecordWrite(topicName string, partitionID int, bytes int) {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	ts, ok := pb.stats[topicName]
	if !ok {
		ts = &TopicPartitionStats{TopicName: topicName}
		pb.stats[topicName] = ts
	}

	for len(ts.Partitions) <= partitionID {
		ts.Partitions = append(ts.Partitions, PartitionLoad{
			PartitionID: len(ts.Partitions),
			windowStart: time.Now(),
		})
	}

	pl := &ts.Partitions[partitionID]
	atomic.AddUint64(&pl.MessageCount, 1)
	atomic.AddUint64(&pl.ByteCount, uint64(bytes))
	pl.LastWrite = time.Now()
	atomic.AddUint64(&pl.windowCount, 1)
}

// GetHotPartitions returns partitions with disproportionate load.
func (pb *PartitionBalancer) GetHotPartitions(topicName string) []int {
	pb.mu.RLock()
	defer pb.mu.RUnlock()

	ts, ok := pb.stats[topicName]
	if !ok || len(ts.Partitions) == 0 {
		return nil
	}

	// Calculate average
	var totalMsgs uint64
	for _, pl := range ts.Partitions {
		totalMsgs += atomic.LoadUint64(&pl.MessageCount)
	}
	avg := float64(totalMsgs) / float64(len(ts.Partitions))

	var hot []int
	for _, pl := range ts.Partitions {
		count := float64(atomic.LoadUint64(&pl.MessageCount))
		if avg > 0 && count > avg*pb.hotThreshold {
			hot = append(hot, pl.PartitionID)
		}
	}
	return hot
}

// GetLoadDistribution returns the message count per partition.
func (pb *PartitionBalancer) GetLoadDistribution(topicName string) map[int]uint64 {
	pb.mu.RLock()
	defer pb.mu.RUnlock()

	result := make(map[int]uint64)
	ts, ok := pb.stats[topicName]
	if !ok {
		return result
	}

	for _, pl := range ts.Partitions {
		result[pl.PartitionID] = atomic.LoadUint64(&pl.MessageCount)
	}
	return result
}

// Evaluate recalculates write rates for all partitions.
func (pb *PartitionBalancer) Evaluate() {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	now := time.Now()
	for _, ts := range pb.stats {
		for i := range ts.Partitions {
			pl := &ts.Partitions[i]
			elapsed := now.Sub(pl.windowStart).Seconds()
			if elapsed > 0 {
				wc := atomic.LoadUint64(&pl.windowCount)
				pl.AvgWriteRate = float64(wc) / elapsed
				atomic.StoreUint64(&pl.windowCount, 0)
				pl.windowStart = now
			}
		}
	}
}

// Reset clears all statistics.
func (pb *PartitionBalancer) Reset() {
	pb.mu.Lock()
	defer pb.mu.Unlock()
	pb.stats = make(map[string]*TopicPartitionStats)
}

// TopicCount returns the number of tracked topics.
func (pb *PartitionBalancer) TopicCount() int {
	pb.mu.RLock()
	defer pb.mu.RUnlock()
	return len(pb.stats)
}