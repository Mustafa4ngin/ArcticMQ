package metrics

import (
	"math"
	"sync"
	"testing"
)

func TestCounterInc(t *testing.T) {
	c := NewCounter("requests", nil)
	c.Inc()
	c.Inc()
	c.Inc()
	if c.Value() != 3 {
		t.Fatalf("expected 3, got %d", c.Value())
	}
}

func TestCounterAdd(t *testing.T) {
	c := NewCounter("bytes", nil)
	c.Add(100)
	c.Add(200)
	if c.Value() != 300 {
		t.Fatalf("expected 300, got %d", c.Value())
	}
}

func TestCounterReset(t *testing.T) {
	c := NewCounter("x", nil)
	c.Inc()
	c.Reset()
	if c.Value() != 0 {
		t.Fatalf("expected 0 after reset, got %d", c.Value())
	}
}

func TestCounterConcurrent(t *testing.T) {
	c := NewCounter("concurrent", nil)
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				c.Inc()
			}
		}()
	}
	wg.Wait()
	if c.Value() != 100000 {
		t.Fatalf("expected 100000, got %d", c.Value())
	}
}

func TestCounterTags(t *testing.T) {
	c := NewCounter("req", map[string]string{"method": "GET"})
	tags := c.Tags()
	if tags["method"] != "GET" {
		t.Fatalf("expected GET, got %s", tags["method"])
	}
}

func TestGaugeSetValue(t *testing.T) {
	g := NewGauge("connections", nil)
	g.Set(42)
	if g.Value() != 42 {
		t.Fatalf("expected 42, got %d", g.Value())
	}
}

func TestGaugeIncDec(t *testing.T) {
	g := NewGauge("active", nil)
	g.Inc()
	g.Inc()
	g.Dec()
	if g.Value() != 1 {
		t.Fatalf("expected 1, got %d", g.Value())
	}
}

func TestGaugeAdd(t *testing.T) {
	g := NewGauge("queue_depth", nil)
	g.Add(10)
	g.Add(-3)
	if g.Value() != 7 {
		t.Fatalf("expected 7, got %d", g.Value())
	}
}

func TestGaugeConcurrent(t *testing.T) {
	g := NewGauge("concurrent", nil)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			g.Inc()
		}()
		go func() {
			defer wg.Done()
			g.Dec()
		}()
	}
	wg.Wait()
	if g.Value() != 0 {
		t.Fatalf("expected 0, got %d", g.Value())
	}
}

func TestHistogramObserve(t *testing.T) {
	h := NewHistogram("latency", DefaultBuckets(), nil)
	h.Observe(0.1)
	h.Observe(0.2)
	h.Observe(0.3)

	if h.Count() != 3 {
		t.Fatalf("expected 3, got %d", h.Count())
	}
	if math.Abs(h.Sum()-0.6) > 0.0001 {
		t.Fatalf("expected sum 0.6, got %f", h.Sum())
	}
}

func TestHistogramMinMax(t *testing.T) {
	h := NewHistogram("latency", DefaultBuckets(), nil)
	h.Observe(5.0)
	h.Observe(1.0)
	h.Observe(10.0)

	if h.Min() != 1.0 {
		t.Fatalf("expected min 1.0, got %f", h.Min())
	}
	if h.Max() != 10.0 {
		t.Fatalf("expected max 10.0, got %f", h.Max())
	}
}

func TestHistogramMean(t *testing.T) {
	h := NewHistogram("latency", DefaultBuckets(), nil)
	h.Observe(10)
	h.Observe(20)
	h.Observe(30)

	if math.Abs(h.Mean()-20) > 0.0001 {
		t.Fatalf("expected mean 20, got %f", h.Mean())
	}
}

func TestHistogramPercentile(t *testing.T) {
	h := NewHistogram("latency", DefaultBuckets(), nil)
	for i := 1; i <= 100; i++ {
		h.Observe(float64(i))
	}

	p50 := h.Percentile(50)
	if p50 < 49 || p50 > 51 {
		t.Fatalf("p50 should be ~50, got %f", p50)
	}

	p99 := h.Percentile(99)
	if p99 < 98 || p99 > 100 {
		t.Fatalf("p99 should be ~99, got %f", p99)
	}
}

func TestHistogramStdDev(t *testing.T) {
	h := NewHistogram("latency", DefaultBuckets(), nil)
	h.Observe(10)
	h.Observe(10)
	h.Observe(10)

	if h.StdDev() != 0 {
		t.Fatalf("expected 0 stddev for uniform values, got %f", h.StdDev())
	}
}

func TestHistogramEmpty(t *testing.T) {
	h := NewHistogram("empty", DefaultBuckets(), nil)
	if h.Min() != 0 {
		t.Fatal("expected 0 for empty min")
	}
	if h.Max() != 0 {
		t.Fatal("expected 0 for empty max")
	}
	if h.Mean() != 0 {
		t.Fatal("expected 0 for empty mean")
	}
	if h.Percentile(50) != 0 {
		t.Fatal("expected 0 for empty percentile")
	}
}

func TestHistogramReset(t *testing.T) {
	h := NewHistogram("reset", DefaultBuckets(), nil)
	h.Observe(1)
	h.Observe(2)
	h.Reset()

	if h.Count() != 0 {
		t.Fatalf("expected 0 after reset, got %d", h.Count())
	}
	if h.Sum() != 0 {
		t.Fatalf("expected 0 sum after reset, got %f", h.Sum())
	}
}

func TestHistogramSnapshot(t *testing.T) {
	h := NewHistogram("snap", DefaultBuckets(), map[string]string{"region": "us"})
	h.Observe(1)
	h.Observe(2)
	h.Observe(3)

	snap := h.Snapshot()
	if snap.Count != 3 {
		t.Fatalf("expected 3, got %d", snap.Count)
	}
	if snap.Name != "snap" {
		t.Fatalf("expected 'snap', got %s", snap.Name)
	}
	if snap.Tags["region"] != "us" {
		t.Fatal("tags not preserved in snapshot")
	}
}

func TestRegistryCounter(t *testing.T) {
	r := NewRegistry()
	c1 := r.Counter("requests", nil)
	c2 := r.Counter("requests", nil)

	c1.Inc()
	if c2.Value() != 1 {
		t.Fatal("same name should return same counter")
	}
}

func TestRegistryGauge(t *testing.T) {
	r := NewRegistry()
	g := r.Gauge("connections", nil)
	g.Set(42)

	g2 := r.Gauge("connections", nil)
	if g2.Value() != 42 {
		t.Fatal("same name should return same gauge")
	}
}

func TestRegistryHistogram(t *testing.T) {
	r := NewRegistry()
	h := r.Histogram("latency", DefaultBuckets(), nil)
	h.Observe(1.0)

	h2 := r.Histogram("latency", DefaultBuckets(), nil)
	if h2.Count() != 1 {
		t.Fatal("same name should return same histogram")
	}
}

func TestRegistrySnapshot(t *testing.T) {
	r := NewRegistry()
	r.Counter("req", nil).Add(100)
	r.Gauge("conn", nil).Set(5)
	r.Histogram("lat", DefaultBuckets(), nil).Observe(0.5)

	snap := r.Snapshot()
	if len(snap.Counters) != 1 {
		t.Fatalf("expected 1 counter, got %d", len(snap.Counters))
	}
	if len(snap.Gauges) != 1 {
		t.Fatalf("expected 1 gauge, got %d", len(snap.Gauges))
	}
	if len(snap.Histograms) != 1 {
		t.Fatalf("expected 1 histogram, got %d", len(snap.Histograms))
	}
}

func TestRegistryReset(t *testing.T) {
	r := NewRegistry()
	r.Counter("req", nil).Add(100)
	r.Gauge("conn", nil).Set(5)
	r.Histogram("lat", DefaultBuckets(), nil).Observe(0.5)

	r.Reset()

	if r.GetCounter("req").Value() != 0 {
		t.Fatal("counter should be 0 after reset")
	}
	if r.GetGauge("conn").Value() != 0 {
		t.Fatal("gauge should be 0 after reset")
	}
}

func TestRegistryNames(t *testing.T) {
	r := NewRegistry()
	r.Counter("c1", nil)
	r.Counter("c2", nil)
	r.Gauge("g1", nil)
	r.Histogram("h1", DefaultBuckets(), nil)

	if len(r.CounterNames()) != 2 {
		t.Fatalf("expected 2 counter names, got %d", len(r.CounterNames()))
	}
	if len(r.GaugeNames()) != 1 {
		t.Fatalf("expected 1 gauge name, got %d", len(r.GaugeNames()))
	}
	if len(r.HistogramNames()) != 1 {
		t.Fatalf("expected 1 histogram name, got %d", len(r.HistogramNames()))
	}
}

// --- Commit 42: metrics histogram window, percentile accuracy, registry snapshot tests ---

func TestHistogramWindowOverflow(t *testing.T) {
	h := NewHistogram("win-test", DefaultBuckets(), nil)
	// Fill window and overflow
	for i := 0; i < defaultWindowSize+100; i++ {
		h.Observe(float64(i))
	}

	if h.Count() != int64(defaultWindowSize+100) {
		t.Fatalf("count should track all observations, got %d", h.Count())
	}

	// Percentile should still work on window
	p50 := h.Percentile(50)
	if p50 <= 0 {
		t.Fatalf("p50 should be positive, got %f", p50)
	}
}

func TestHistogramPercentileAccuracyKnownData(t *testing.T) {
	h := NewHistogram("known", nil, nil)
	// Insert known values: 1, 2, 3, ..., 100
	for i := 1; i <= 100; i++ {
		h.Observe(float64(i))
	}

	p0 := h.Percentile(0)
	if p0 != 1.0 {
		t.Fatalf("p0 expected 1, got %f", p0)
	}

	p100 := h.Percentile(100)
	if p100 != 100.0 {
		t.Fatalf("p100 expected 100, got %f", p100)
	}

	p50 := h.Percentile(50)
	if p50 < 49 || p50 > 51 {
		t.Fatalf("p50 expected ~50, got %f", p50)
	}
}

func TestHistogramStdDevKnown(t *testing.T) {
	h := NewHistogram("stddev", nil, nil)
	// Values: 2, 4, 4, 4, 5, 5, 7, 9 → mean=5, stddev≈2.0
	values := []float64{2, 4, 4, 4, 5, 5, 7, 9}
	for _, v := range values {
		h.Observe(v)
	}

	sd := h.StdDev()
	if sd < 1.5 || sd > 2.5 {
		t.Fatalf("expected stddev ~2.0, got %f", sd)
	}
}

func TestHistogramBucketCounts(t *testing.T) {
	h := NewHistogram("buckets", []float64{1.0, 5.0, 10.0}, nil)
	h.Observe(0.5)
	h.Observe(3.0)
	h.Observe(7.0)
	h.Observe(15.0)

	counts := h.BucketCounts()
	if counts[1.0] != 1 {
		t.Fatalf("bucket 1.0: expected 1, got %d", counts[1.0])
	}
}

func TestRegistrySnapshotValues(t *testing.T) {
	r := NewRegistry()
	r.Counter("total_requests", nil).Add(42)
	r.Gauge("active_connections", nil).Set(7)
	h := r.Histogram("request_latency", DefaultBuckets(), nil)
	h.Observe(0.1)
	h.Observe(0.5)

	snap := r.Snapshot()
	if snap.Counters["total_requests"] != 42 {
		t.Fatalf("counter: expected 42, got %d", snap.Counters["total_requests"])
	}
	if snap.Gauges["active_connections"] != 7 {
		t.Fatalf("gauge: expected 7, got %d", snap.Gauges["active_connections"])
	}
	if snap.Histograms["request_latency"].Count != 2 {
		t.Fatalf("histogram count: expected 2, got %d", snap.Histograms["request_latency"].Count)
	}
}

func TestRegistryResetPreservesMetrics(t *testing.T) {
	r := NewRegistry()
	c := r.Counter("req", nil)
	c.Add(100)
	r.Reset()

	// Counter should be zero but still registered
	c2 := r.GetCounter("req")
	if c2 == nil {
		t.Fatal("counter should still exist after reset")
	}
	if c2.Value() != 0 {
		t.Fatalf("expected 0, got %d", c2.Value())
	}
}

func TestMakeKeyDeterministic(t *testing.T) {
	tags := map[string]string{"b": "2", "a": "1", "c": "3"}
	k1 := makeKey("metric", tags)
	k2 := makeKey("metric", tags)
	if k1 != k2 {
		t.Fatal("makeKey should be deterministic")
	}
}

func TestMakeKeyNoTags(t *testing.T) {
	k := makeKey("metric", nil)
	if k != "metric" {
		t.Fatalf("expected 'metric', got %s", k)
	}
}

func TestCounterConcurrentMany(t *testing.T) {
	c := NewCounter("stress", nil)
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				c.Inc()
			}
		}()
	}
	wg.Wait()
	if c.Value() != 100000 {
		t.Fatalf("expected 100000, got %d", c.Value())
	}
}

func TestHistogramNameAndTags(t *testing.T) {
	h := NewHistogram("test-hist", nil, map[string]string{"env": "prod"})
	if h.Name() != "test-hist" {
		t.Fatalf("expected 'test-hist', got %s", h.Name())
	}
}

func TestGaugeName(t *testing.T) {
	g := NewGauge("test-gauge", nil)
	if g.Name() != "test-gauge" {
		t.Fatalf("expected 'test-gauge', got %s", g.Name())
	}
}

func TestCounterName(t *testing.T) {
	c := NewCounter("test-counter", nil)
	if c.Name() != "test-counter" {
		t.Fatalf("expected 'test-counter', got %s", c.Name())
	}
}

func TestRegistryTaggedMetrics(t *testing.T) {
	r := NewRegistry()
	c1 := r.Counter("req", map[string]string{"method": "GET"})
	c2 := r.Counter("req", map[string]string{"method": "POST"})

	c1.Inc()
	c2.Add(5)

	if c1.Value() != 1 {
		t.Fatalf("GET counter: expected 1, got %d", c1.Value())
	}
	if c2.Value() != 5 {
		t.Fatalf("POST counter: expected 5, got %d", c2.Value())
	}
}