package consumer

import (
	"errors"
	"sync"
	"time"
)

var (
	ErrGroupExists    = errors.New("consumer group already exists")
	ErrGroupNotFound  = errors.New("consumer group not found")
	ErrMemberNotFound = errors.New("member not found in group")
	ErrAlreadyJoined  = errors.New("member already in group")
)

type MemberState uint8

const (
	MemberActive  MemberState = 0
	MemberIdle    MemberState = 1
	MemberLeaving MemberState = 2
)

type Member struct {
	ID            string
	GroupID       string
	Partitions    []int
	State         MemberState
	JoinedAt      time.Time
	LastHeartbeat time.Time
	ProcessedCount uint64
}

type Group struct {
	mu           sync.RWMutex
	ID           string
	Topic        string
	Members      map[string]*Member
	Generation   uint64
	TotalParts   int
	Assignments  map[int]string // partition -> member ID
	CreatedAt    time.Time
}

func NewGroup(id, topic string, totalPartitions int) *Group {
	return &Group{
		ID:          id,
		Topic:       topic,
		Members:     make(map[string]*Member),
		Assignments: make(map[int]string),
		TotalParts:  totalPartitions,
		CreatedAt:   time.Now(),
	}
}

func (g *Group) Join(memberID string) (*Member, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if _, exists := g.Members[memberID]; exists {
		return nil, ErrAlreadyJoined
	}

	now := time.Now()
	m := &Member{
		ID:            memberID,
		GroupID:       g.ID,
		State:         MemberActive,
		JoinedAt:      now,
		LastHeartbeat: now,
	}

	g.Members[memberID] = m
	g.Generation++
	g.rebalance()

	return m, nil
}

func (g *Group) Leave(memberID string) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if _, exists := g.Members[memberID]; !exists {
		return ErrMemberNotFound
	}

	delete(g.Members, memberID)
	g.Generation++
	g.rebalance()

	return nil
}

func (g *Group) Heartbeat(memberID string) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	m, exists := g.Members[memberID]
	if !exists {
		return ErrMemberNotFound
	}

	m.LastHeartbeat = time.Now()
	m.State = MemberActive
	return nil
}

func (g *Group) GetMember(memberID string) (*Member, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	m, ok := g.Members[memberID]
	return m, ok
}

func (g *Group) MemberCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.Members)
}

func (g *Group) GetAssignment(memberID string) []int {
	g.mu.RLock()
	defer g.mu.RUnlock()

	m, ok := g.Members[memberID]
	if !ok {
		return nil
	}
	result := make([]int, len(m.Partitions))
	copy(result, m.Partitions)
	return result
}

func (g *Group) PartitionOwner(partition int) (string, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	owner, ok := g.Assignments[partition]
	return owner, ok
}

func (g *Group) ExpireMembers(timeout time.Duration) []string {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()
	var expired []string

	for id, m := range g.Members {
		if now.Sub(m.LastHeartbeat) > timeout {
			expired = append(expired, id)
			delete(g.Members, id)
		}
	}

	if len(expired) > 0 {
		g.Generation++
		g.rebalance()
	}

	return expired
}

// Round-robin partition assignment: partition i goes to member i % numMembers
func (g *Group) rebalance() {
	for k := range g.Assignments {
		delete(g.Assignments, k)
	}
	for _, m := range g.Members {
		m.Partitions = nil
	}

	if len(g.Members) == 0 {
		return
	}

	memberList := make([]*Member, 0, len(g.Members))
	for _, m := range g.Members {
		memberList = append(memberList, m)
	}

	sortMembers(memberList)

	for p := 0; p < g.TotalParts; p++ {
		idx := p % len(memberList)
		m := memberList[idx]
		m.Partitions = append(m.Partitions, p)
		g.Assignments[p] = m.ID
	}
}

func sortMembers(members []*Member) {
	for i := 1; i < len(members); i++ {
		key := members[i]
		j := i - 1
		for j >= 0 && members[j].ID > key.ID {
			members[j+1] = members[j]
			j--
		}
		members[j+1] = key
	}
}