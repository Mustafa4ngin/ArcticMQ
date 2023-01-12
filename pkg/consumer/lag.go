package consumer

import (
	"sync"
	"time"
)

// LagCalculator computes per-partition and total consumer lag.
type LagCalculator struct {
	mu           sync.RWMutex
	offsetStore  *OffsetStore
	partitionEnd map[string]map[int]uint64 // topic -> partition -> latest offset
}

// PartitionLag holds lag information for a single partition.
type PartitionLag struct {
	Topic      string
	Partition  int
	GroupID    string
	Committed  uint64
	Latest     uint64
	Lag        uint64
	LastCommit time.Time
}

// GroupLag holds aggregate lag information for a consumer group.
type GroupLag struct {
	GroupID    string
	Topic     string
	TotalLag  uint64
	Partitions []PartitionLag
}

// NewLagCalculator creates a new lag calculator.
func NewLagCalculator(store *OffsetStore) *LagCalculator {
	return &LagCalculator{
		offsetStore:  store,
		partitionEnd: make(map[string]map[int]uint64),
	}
}

// UpdateEndOffset sets the latest offset for a topic partition.
func (lc *LagCalculator) UpdateEndOffset(topic string, partition int, offset uint64) {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	if _, ok := lc.partitionEnd[topic]; !ok {
		lc.partitionEnd[topic] = make(map[int]uint64)
	}
	lc.partitionEnd[topic][partition] = offset
}

// GetGroupLag computes lag for a specific consumer group on a topic.
func (lc *LagCalculator) GetGroupLag(groupID, topic string) GroupLag {
	lc.mu.RLock()
	endOffsets, ok := lc.partitionEnd[topic]
	lc.mu.RUnlock()

	result := GroupLag{
		GroupID: groupID,
		Topic:  topic,
	}

	if !ok {
		return result
	}

	for partition, latest := range endOffsets {
		committed, found := lc.offsetStore.Fetch(groupID, partition)
		lag := latest
		if found && latest > committed {
			lag = latest - committed
		} else if found {
			lag = 0
		}

		ts, _ := lc.offsetStore.LastCommitTime(groupID, partition)

		pl := PartitionLag{
			Topic:      topic,
			Partition:  partition,
			GroupID:    groupID,
			Committed:  committed,
			Latest:     latest,
			Lag:        lag,
			LastCommit: ts,
		}
		result.Partitions = append(result.Partitions, pl)
		result.TotalLag += lag
	}

	return result
}

// GetTotalLag returns the total lag across all partitions for a group/topic.
func (lc *LagCalculator) GetTotalLag(groupID, topic string) uint64 {
	return lc.GetGroupLag(groupID, topic).TotalLag
}

// GetAllGroupLags computes lag for all known consumer groups.
func (lc *LagCalculator) GetAllGroupLags(topic string) []GroupLag {
	groups := lc.offsetStore.Groups()
	lags := make([]GroupLag, 0, len(groups))
	for _, g := range groups {
		lag := lc.GetGroupLag(g, topic)
		if len(lag.Partitions) > 0 {
			lags = append(lags, lag)
		}
	}
	return lags
}

// MaxLagPartition returns the partition with the highest lag.
func (lc *LagCalculator) MaxLagPartition(groupID, topic string) (int, uint64) {
	gl := lc.GetGroupLag(groupID, topic)

	maxPartition := -1
	var maxLag uint64

	for _, pl := range gl.Partitions {
		if pl.Lag > maxLag {
			maxLag = pl.Lag
			maxPartition = pl.Partition
		}
	}
	return maxPartition, maxLag
}