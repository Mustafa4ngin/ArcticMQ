package consumer

import (
	"sync"
	"time"
)

type OffsetCommit struct {
	Offset    uint64
	Timestamp time.Time
	Metadata  string
}

type OffsetStore struct {
	mu      sync.RWMutex
	offsets map[string]map[int]*OffsetCommit // group -> partition -> commit
}

func NewOffsetStore() *OffsetStore {
	return &OffsetStore{
		offsets: make(map[string]map[int]*OffsetCommit),
	}
}

func (s *OffsetStore) Commit(groupID string, partition int, offset uint64, metadata string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.offsets[groupID]; !ok {
		s.offsets[groupID] = make(map[int]*OffsetCommit)
	}

	s.offsets[groupID][partition] = &OffsetCommit{
		Offset:    offset,
		Timestamp: time.Now(),
		Metadata:  metadata,
	}
}

func (s *OffsetStore) Fetch(groupID string, partition int) (uint64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	parts, ok := s.offsets[groupID]
	if !ok {
		return 0, false
	}

	commit, ok := parts[partition]
	if !ok {
		return 0, false
	}
	return commit.Offset, true
}

func (s *OffsetStore) FetchAll(groupID string) map[int]uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	parts, ok := s.offsets[groupID]
	if !ok {
		return nil
	}

	result := make(map[int]uint64, len(parts))
	for p, c := range parts {
		result[p] = c.Offset
	}
	return result
}

func (s *OffsetStore) Reset(groupID string, partition int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if parts, ok := s.offsets[groupID]; ok {
		delete(parts, partition)
	}
}

func (s *OffsetStore) ResetGroup(groupID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.offsets, groupID)
}

func (s *OffsetStore) Lag(groupID string, partition int, latestOffset uint64) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	parts, ok := s.offsets[groupID]
	if !ok {
		return latestOffset
	}

	commit, ok := parts[partition]
	if !ok {
		return latestOffset
	}

	if latestOffset <= commit.Offset {
		return 0
	}
	return latestOffset - commit.Offset
}

func (s *OffsetStore) TotalLag(groupID string, latestOffsets map[int]uint64) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var total uint64
	parts := s.offsets[groupID]

	for partition, latest := range latestOffsets {
		if parts == nil {
			total += latest
			continue
		}
		commit, ok := parts[partition]
		if !ok {
			total += latest
			continue
		}
		if latest > commit.Offset {
			total += latest - commit.Offset
		}
	}
	return total
}

func (s *OffsetStore) Groups() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	groups := make([]string, 0, len(s.offsets))
	for g := range s.offsets {
		groups = append(groups, g)
	}
	return groups
}

func (s *OffsetStore) LastCommitTime(groupID string, partition int) (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	parts, ok := s.offsets[groupID]
	if !ok {
		return time.Time{}, false
	}
	commit, ok := parts[partition]
	if !ok {
		return time.Time{}, false
	}
	return commit.Timestamp, true
}