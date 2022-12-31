package metrics

import (
	"math"
	"sort"
	"sync"
)

const defaultWindowSize = 8192

type Histogram struct {
	mu      sync.Mutex
	name    string
	window  []float64
	winPos  int
	winFull bool
	count   int64
	sum     float64
	sumSq   float64
	min     float64
	max     float64
	buckets []float64
	counts  []int64
	tags    map[string]string
}

func NewHistogram(name string, buckets []float64, tags map[string]string) *Histogram {
	if tags == nil {
		tags = make(map[string]string)
	}
	sort.Float64s(buckets)
	return &Histogram{
		name:    name,
		window:  make([]float64, defaultWindowSize),
		min:     math.MaxFloat64,
		max:     -math.MaxFloat64,
		buckets: buckets,
		counts:  make([]int64, len(buckets)+1),
		tags:    tags,
	}
}

func DefaultBuckets() []float64 {
	return []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
}

func (h *Histogram) Observe(value float64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.window[h.winPos] = value
	h.winPos++
	if h.winPos >= len(h.window) {
		h.winPos = 0
		h.winFull = true
	}

	h.count++
	h.sum += value
	h.sumSq += value * value

	if value < h.min {
		h.min = value
	}
	if value > h.max {
		h.max = value
	}

	idx := sort.SearchFloat64s(h.buckets, value)
	h.counts[idx]++
}

func (h *Histogram) windowLen() int {
	if h.winFull {
		return len(h.window)
	}
	return h.winPos
}

func (h *Histogram) Count() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.count
}

func (h *Histogram) Sum() float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sum
}

func (h *Histogram) Mean() float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return 0
	}
	return h.sum / float64(h.count)
}

func (h *Histogram) Min() float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return 0
	}
	return h.min
}

func (h *Histogram) Max() float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return 0
	}
	return h.max
}

func (h *Histogram) Percentile(p float64) float64 {
	h.mu.Lock()
	defer h.mu.Unlock()

	n := h.windowLen()
	if n == 0 {
		return 0
	}

	sorted := make([]float64, n)
	copy(sorted, h.window[:n])
	sort.Float64s(sorted)

	rank := p / 100.0 * float64(n-1)
	lower := int(math.Floor(rank))
	upper := int(math.Ceil(rank))
	frac := rank - float64(lower)

	if lower == upper || upper >= n {
		return sorted[lower]
	}

	return sorted[lower]*(1-frac) + sorted[upper]*frac
}

func (h *Histogram) StdDev() float64 {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.count < 2 {
		return 0
	}

	mean := h.sum / float64(h.count)
	variance := (h.sumSq / float64(h.count)) - (mean * mean)
	if variance < 0 {
		variance = 0
	}

	return math.Sqrt(variance)
}

func (h *Histogram) BucketCounts() map[float64]int64 {
	h.mu.Lock()
	defer h.mu.Unlock()

	result := make(map[float64]int64, len(h.buckets))
	for i, b := range h.buckets {
		result[b] = h.counts[i]
	}
	return result
}

func (h *Histogram) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.winPos = 0
	h.winFull = false
	h.count = 0
	h.sum = 0
	h.sumSq = 0
	h.min = math.MaxFloat64
	h.max = -math.MaxFloat64
	for i := range h.counts {
		h.counts[i] = 0
	}
}

func (h *Histogram) Snapshot() HistogramSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()

	snap := HistogramSnapshot{
		Name:  h.name,
		Count: h.count,
		Sum:   h.sum,
		Tags:  make(map[string]string, len(h.tags)),
	}

	for k, v := range h.tags {
		snap.Tags[k] = v
	}

	if h.count > 0 {
		snap.Min = h.min
		snap.Max = h.max
		snap.Mean = h.sum / float64(h.count)
	}

	return snap
}

func (h *Histogram) Name() string {
	return h.name
}

type HistogramSnapshot struct {
	Name  string
	Count int64
	Sum   float64
	Min   float64
	Max   float64
	Mean  float64
	Tags  map[string]string
}