package server

import (
	"sync"
	"time"
)

// ComponentStatus represents the health of a system component.
type ComponentStatus uint8

const (
	StatusHealthy   ComponentStatus = 0
	StatusDegraded  ComponentStatus = 1
	StatusUnhealthy ComponentStatus = 2
)

// ComponentHealth describes a single component's health.
type ComponentHealth struct {
	Name      string
	Status    ComponentStatus
	Message   string
	CheckedAt time.Time
	Latency   time.Duration
}

// HealthReport is the aggregate health report.
type HealthReport struct {
	Overall    ComponentStatus
	Components []ComponentHealth
	CheckedAt  time.Time
	Uptime     time.Duration
}

// HealthChecker manages component health checks.
type HealthChecker struct {
	mu         sync.RWMutex
	checks     map[string]HealthCheckFunc
	results    map[string]ComponentHealth
	startedAt  time.Time
}

// HealthCheckFunc is a function that performs a health check.
type HealthCheckFunc func() (ComponentStatus, string)

// NewHealthChecker creates a new health checker.
func NewHealthChecker() *HealthChecker {
	return &HealthChecker{
		checks:    make(map[string]HealthCheckFunc),
		results:   make(map[string]ComponentHealth),
		startedAt: time.Now(),
	}
}

// Register adds a health check for a named component.
func (hc *HealthChecker) Register(name string, check HealthCheckFunc) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	hc.checks[name] = check
}

// Unregister removes a health check.
func (hc *HealthChecker) Unregister(name string) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	delete(hc.checks, name)
	delete(hc.results, name)
}

// Check runs all registered health checks and returns a report.
func (hc *HealthChecker) Check() HealthReport {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	report := HealthReport{
		Overall:   StatusHealthy,
		CheckedAt: time.Now(),
		Uptime:    time.Since(hc.startedAt),
	}

	for name, checkFn := range hc.checks {
		start := time.Now()
		status, msg := checkFn()
		latency := time.Since(start)

		ch := ComponentHealth{
			Name:      name,
			Status:    status,
			Message:   msg,
			CheckedAt: time.Now(),
			Latency:   latency,
		}

		hc.results[name] = ch
		report.Components = append(report.Components, ch)

		if status > report.Overall {
			report.Overall = status
		}
	}

	return report
}

// IsHealthy returns true if all components are healthy.
func (hc *HealthChecker) IsHealthy() bool {
	report := hc.Check()
	return report.Overall == StatusHealthy
}

// GetComponent returns the last health result for a named component.
func (hc *HealthChecker) GetComponent(name string) (ComponentHealth, bool) {
	hc.mu.RLock()
	defer hc.mu.RUnlock()
	ch, ok := hc.results[name]
	return ch, ok
}

// ComponentCount returns the number of registered checks.
func (hc *HealthChecker) ComponentCount() int {
	hc.mu.RLock()
	defer hc.mu.RUnlock()
	return len(hc.checks)
}

// String returns a text representation of a component status.
func (s ComponentStatus) String() string {
	switch s {
	case StatusHealthy:
		return "healthy"
	case StatusDegraded:
		return "degraded"
	case StatusUnhealthy:
		return "unhealthy"
	default:
		return "unknown"
	}
}