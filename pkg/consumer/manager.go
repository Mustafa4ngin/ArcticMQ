package consumer

import (
	"sync"
)

type Manager struct {
	mu     sync.RWMutex
	groups map[string]*Group
}

func NewManager() *Manager {
	return &Manager{
		groups: make(map[string]*Group),
	}
}

func (m *Manager) CreateGroup(id, topic string, partitions int) (*Group, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.groups[id]; exists {
		return nil, ErrGroupExists
	}

	g := NewGroup(id, topic, partitions)
	m.groups[id] = g
	return g, nil
}

func (m *Manager) GetGroup(id string) (*Group, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	g, ok := m.groups[id]
	if !ok {
		return nil, ErrGroupNotFound
	}
	return g, nil
}

func (m *Manager) DeleteGroup(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.groups[id]; !ok {
		return ErrGroupNotFound
	}
	delete(m.groups, id)
	return nil
}

func (m *Manager) ListGroups() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.groups))
	for k := range m.groups {
		names = append(names, k)
	}
	return names
}

func (m *Manager) GroupCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.groups)
}