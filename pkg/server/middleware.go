package server

import (
	"sync"
	"time"
)

// Hook represents a lifecycle event hook.
type Hook uint8

const (
	HookOnConnect    Hook = 0
	HookOnDisconnect Hook = 1
	HookOnMessage    Hook = 2
	HookOnError      Hook = 3
	HookOnAuth       Hook = 4
)

// MiddlewareFunc is a function that processes connection lifecycle events.
type MiddlewareFunc func(ctx *MiddlewareContext) error

// MiddlewareContext provides context for middleware execution.
type MiddlewareContext struct {
	ConnID    string
	Hook      Hook
	Timestamp time.Time
	Data      map[string]interface{}
	Aborted   bool
}

// NewMiddlewareContext creates a new context.
func NewMiddlewareContext(connID string, hook Hook) *MiddlewareContext {
	return &MiddlewareContext{
		ConnID:    connID,
		Hook:      hook,
		Timestamp: time.Now(),
		Data:      make(map[string]interface{}),
	}
}

// Abort stops further middleware execution.
func (ctx *MiddlewareContext) Abort() {
	ctx.Aborted = true
}

// Set stores a value in the context.
func (ctx *MiddlewareContext) Set(key string, value interface{}) {
	ctx.Data[key] = value
}

// Get retrieves a value from the context.
func (ctx *MiddlewareContext) Get(key string) (interface{}, bool) {
	v, ok := ctx.Data[key]
	return v, ok
}

// MiddlewareChain manages an ordered list of middleware functions.
type MiddlewareChain struct {
	mu          sync.RWMutex
	middlewares map[Hook][]MiddlewareFunc
	stats       MiddlewareStats
}

// MiddlewareStats tracks middleware execution.
type MiddlewareStats struct {
	TotalExecutions uint64
	TotalErrors     uint64
	TotalAborted    uint64
}

// NewMiddlewareChain creates a new middleware chain.
func NewMiddlewareChain() *MiddlewareChain {
	return &MiddlewareChain{
		middlewares: make(map[Hook][]MiddlewareFunc),
	}
}

// Use registers a middleware for a specific hook.
func (mc *MiddlewareChain) Use(hook Hook, fn MiddlewareFunc) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.middlewares[hook] = append(mc.middlewares[hook], fn)
}

// Execute runs all middleware for a given hook.
func (mc *MiddlewareChain) Execute(ctx *MiddlewareContext) error {
	mc.mu.RLock()
	fns := mc.middlewares[ctx.Hook]
	mc.mu.RUnlock()

	mc.stats.TotalExecutions++

	for _, fn := range fns {
		if ctx.Aborted {
			mc.stats.TotalAborted++
			return nil
		}

		if err := fn(ctx); err != nil {
			mc.stats.TotalErrors++
			return err
		}
	}
	return nil
}

// Count returns the number of registered middleware for a hook.
func (mc *MiddlewareChain) Count(hook Hook) int {
	mc.mu.RLock()
	defer mc.mu.RUnlock()
	return len(mc.middlewares[hook])
}

// TotalCount returns the total number of registered middleware.
func (mc *MiddlewareChain) TotalCount() int {
	mc.mu.RLock()
	defer mc.mu.RUnlock()

	total := 0
	for _, fns := range mc.middlewares {
		total += len(fns)
	}
	return total
}

// Clear removes all middleware for a specific hook.
func (mc *MiddlewareChain) Clear(hook Hook) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	delete(mc.middlewares, hook)
}

// ClearAll removes all middleware.
func (mc *MiddlewareChain) ClearAll() {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.middlewares = make(map[Hook][]MiddlewareFunc)
}

// Stats returns middleware execution statistics.
func (mc *MiddlewareChain) Stats() MiddlewareStats {
	return mc.stats
}

// String returns the hook name.
func (h Hook) String() string {
	switch h {
	case HookOnConnect:
		return "OnConnect"
	case HookOnDisconnect:
		return "OnDisconnect"
	case HookOnMessage:
		return "OnMessage"
	case HookOnError:
		return "OnError"
	case HookOnAuth:
		return "OnAuth"
	default:
		return "Unknown"
	}
}