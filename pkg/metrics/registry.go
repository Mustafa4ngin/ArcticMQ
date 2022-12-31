package metrics

import (
	"sort"
	"strings"
	"sync"
)

type Registry struct {
	mu         sync.RWMutex
	counters   map[string]*Counter
	gauges     map[string]*Gauge
	histograms map[string]*Histogram
}

func NewRegistry() *Registry {
	return &Registry{
		counters:   make(map[string]*Counter),
		gauges:     make(map[string]*Gauge),
		histograms: make(map[string]*Histogram),
	}
}

func (r *Registry) Counter(name string, tags map[string]string) *Counter {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := makeKey(name, tags)
	if c, ok := r.counters[key]; ok {
		return c
	}

	c := NewCounter(name, tags)
	r.counters[key] = c
	return c
}

func (r *Registry) Gauge(name string, tags map[string]string) *Gauge {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := makeKey(name, tags)
	if g, ok := r.gauges[key]; ok {
		return g
	}

	g := NewGauge(name, tags)
	r.gauges[key] = g
	return g
}

func (r *Registry) Histogram(name string, buckets []float64, tags map[string]string) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := makeKey(name, tags)
	if h, ok := r.histograms[key]; ok {
		return h
	}

	h := NewHistogram(name, buckets, tags)
	r.histograms[key] = h
	return h
}

func (r *Registry) GetCounter(name string) *Counter {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if c, ok := r.counters[name]; ok {
		return c
	}
	for _, c := range r.counters {
		if c.Name() == name {
			return c
		}
	}
	return nil
}

func (r *Registry) GetGauge(name string) *Gauge {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if g, ok := r.gauges[name]; ok {
		return g
	}
	for _, g := range r.gauges {
		if g.Name() == name {
			return g
		}
	}
	return nil
}

func (r *Registry) CounterNames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	names := make([]string, 0, len(r.counters))
	for _, c := range r.counters {
		names = append(names, c.Name())
	}
	return names
}

func (r *Registry) GaugeNames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	names := make([]string, 0, len(r.gauges))
	for _, g := range r.gauges {
		names = append(names, g.Name())
	}
	return names
}

func (r *Registry) HistogramNames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	names := make([]string, 0, len(r.histograms))
	for _, h := range r.histograms {
		names = append(names, h.Name())
	}
	return names
}

func (r *Registry) Snapshot() RegistrySnapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()

	snap := RegistrySnapshot{
		Counters:   make(map[string]int64, len(r.counters)),
		Gauges:     make(map[string]int64, len(r.gauges)),
		Histograms: make(map[string]HistogramSnapshot, len(r.histograms)),
	}

	for key, c := range r.counters {
		snap.Counters[key] = c.Value()
	}
	for key, g := range r.gauges {
		snap.Gauges[key] = g.Value()
	}
	for key, h := range r.histograms {
		snap.Histograms[key] = h.Snapshot()
	}

	return snap
}

func (r *Registry) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, c := range r.counters {
		c.Reset()
	}
	for _, g := range r.gauges {
		g.Set(0)
	}
	for _, h := range r.histograms {
		h.Reset()
	}
}

type RegistrySnapshot struct {
	Counters   map[string]int64
	Gauges     map[string]int64
	Histograms map[string]HistogramSnapshot
}

func makeKey(name string, tags map[string]string) string {
	if len(tags) == 0 {
		return name
	}

	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var b strings.Builder
	b.Grow(len(name) + len(tags)*16)
	b.WriteString(name)
	for _, k := range keys {
		b.WriteByte('|')
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(tags[k])
	}
	return b.String()
}