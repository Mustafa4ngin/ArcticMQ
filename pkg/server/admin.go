package server

import (
	"errors"
	"sync"
	"time"
)

var (
	ErrAdminDisabled   = errors.New("admin API is disabled")
	ErrResourceNotFound = errors.New("resource not found")
	ErrInvalidRequest  = errors.New("invalid admin request")
)

// AdminAction represents an admin API action type.
type AdminAction string

const (
	AdminListTopics    AdminAction = "list_topics"
	AdminCreateTopic   AdminAction = "create_topic"
	AdminDeleteTopic   AdminAction = "delete_topic"
	AdminListGroups    AdminAction = "list_groups"
	AdminGetStats      AdminAction = "get_stats"
	AdminFlushStorage  AdminAction = "flush_storage"
	AdminCompact       AdminAction = "compact"
	AdminResetMetrics  AdminAction = "reset_metrics"
)

// AdminRequest represents an incoming admin API request.
type AdminRequest struct {
	Action     AdminAction
	Resource   string
	Parameters map[string]string
	RequestedBy string
	RequestedAt time.Time
}

// AdminResponse represents the response to an admin request.
type AdminResponse struct {
	Success bool
	Message string
	Data    map[string]interface{}
	Error   string
}

// AdminHandler handles administrative API requests.
type AdminHandler struct {
	mu       sync.RWMutex
	enabled  bool
	handlers map[AdminAction]AdminHandlerFunc
	stats    AdminStats
}

// AdminHandlerFunc processes a specific admin action.
type AdminHandlerFunc func(req AdminRequest) AdminResponse

// AdminStats tracks admin API usage.
type AdminStats struct {
	TotalRequests uint64
	TotalErrors   uint64
	LastRequestAt time.Time
}

// NewAdminHandler creates a new admin API handler.
func NewAdminHandler(enabled bool) *AdminHandler {
	return &AdminHandler{
		enabled:  enabled,
		handlers: make(map[AdminAction]AdminHandlerFunc),
	}
}

// Register adds a handler for a specific admin action.
func (ah *AdminHandler) Register(action AdminAction, fn AdminHandlerFunc) {
	ah.mu.Lock()
	defer ah.mu.Unlock()
	ah.handlers[action] = fn
}

// Handle processes an admin request.
func (ah *AdminHandler) Handle(req AdminRequest) AdminResponse {
	ah.mu.RLock()
	defer ah.mu.RUnlock()

	if !ah.enabled {
		ah.stats.TotalErrors++
		return AdminResponse{
			Success: false,
			Error:   ErrAdminDisabled.Error(),
		}
	}

	ah.stats.TotalRequests++
	ah.stats.LastRequestAt = time.Now()

	handler, ok := ah.handlers[req.Action]
	if !ok {
		ah.stats.TotalErrors++
		return AdminResponse{
			Success: false,
			Error:   "unknown admin action: " + string(req.Action),
		}
	}

	resp := handler(req)
	if !resp.Success {
		ah.stats.TotalErrors++
	}
	return resp
}

// IsEnabled returns whether the admin API is enabled.
func (ah *AdminHandler) IsEnabled() bool {
	ah.mu.RLock()
	defer ah.mu.RUnlock()
	return ah.enabled
}

// SetEnabled enables or disables the admin API.
func (ah *AdminHandler) SetEnabled(enabled bool) {
	ah.mu.Lock()
	defer ah.mu.Unlock()
	ah.enabled = enabled
}

// Stats returns admin API statistics.
func (ah *AdminHandler) Stats() AdminStats {
	ah.mu.RLock()
	defer ah.mu.RUnlock()
	return ah.stats
}

// RegisteredActions returns a list of registered admin actions.
func (ah *AdminHandler) RegisteredActions() []AdminAction {
	ah.mu.RLock()
	defer ah.mu.RUnlock()

	actions := make([]AdminAction, 0, len(ah.handlers))
	for action := range ah.handlers {
		actions = append(actions, action)
	}
	return actions
}