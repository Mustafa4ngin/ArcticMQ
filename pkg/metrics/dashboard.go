package metrics

import (
	"sync"
	"time"
)

// DashboardData aggregates metrics for display.
type DashboardData struct {
	Timestamp       time.Time
	Uptime          time.Duration
	CounterSummary  []CounterSummary
	GaugeSummary    []GaugeSummary
	HistogramSummary []HistogramSummaryEntry
}

// CounterSummary summarizes a counter metric.
type CounterSummary struct {
	Name  string
	Value int64
	Tags  map[string]string
}

// GaugeSummary summarizes a gauge metric.
type GaugeSummary struct {
	Name  string
	Value int64
	Tags  map[string]string
}

// HistogramSummaryEntry summarizes a histogram metric.
type HistogramSummaryEntry struct {
	Name  string
	Count int64
	Sum   float64
	Min   float64
	Max   float64
	Mean  float64
	Tags  map[string]string
}

// DashboardAggregator builds dashboard data from a registry.
type DashboardAggregator struct {
	mu        sync.RWMutex
	registry  *Registry
	startedAt time.Time
}

// NewDashboardAggregator creates a dashboard data aggregator.
func NewDashboardAggregator(registry *Registry) *DashboardAggregator {
	return &DashboardAggregator{
		registry:  registry,
		startedAt: time.Now(),
	}
}

// Aggregate builds the dashboard data from the current registry state.
func (da *DashboardAggregator) Aggregate() DashboardData {
	snap := da.registry.Snapshot()
	dd := DashboardData{
		Timestamp: time.Now(),
		Uptime:    time.Since(da.startedAt),
	}

	for key, val := range snap.Counters {
		name, tags := splitKeyTags(key)
		dd.CounterSummary = append(dd.CounterSummary, CounterSummary{
			Name:  name,
			Value: val,
			Tags:  tags,
		})
	}

	for key, val := range snap.Gauges {
		name, tags := splitKeyTags(key)
		dd.GaugeSummary = append(dd.GaugeSummary, GaugeSummary{
			Name:  name,
			Value: val,
			Tags:  tags,
		})
	}

	for key, h := range snap.Histograms {
		name, tags := splitKeyTags(key)
		dd.HistogramSummary = append(dd.HistogramSummary, HistogramSummaryEntry{
			Name:  name,
			Count: h.Count,
			Sum:   h.Sum,
			Min:   h.Min,
			Max:   h.Max,
			Mean:  h.Mean,
			Tags:  tags,
		})
	}

	return dd
}

// CounterCount returns the number of counters.
func (da *DashboardAggregator) CounterCount() int {
	return len(da.registry.CounterNames())
}

// GaugeCount returns the number of gauges.
func (da *DashboardAggregator) GaugeCount() int {
	return len(da.registry.GaugeNames())
}

// HistogramCount returns the number of histograms.
func (da *DashboardAggregator) HistogramCount() int {
	return len(da.registry.HistogramNames())
}

func splitKeyTags(key string) (string, map[string]string) {
	tags := make(map[string]string)
	parts := splitBy(key, '|')
	if len(parts) <= 1 {
		return key, tags
	}

	name := parts[0]
	for _, p := range parts[1:] {
		kv := splitBy(p, '=')
		if len(kv) == 2 {
			tags[kv[0]] = kv[1]
		}
	}
	return name, tags
}

func splitBy(s string, sep byte) []string {
	var result []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == sep {
			result = append(result, s[start:i])
			start = i + 1
		}
	}
	result = append(result, s[start:])
	return result
}