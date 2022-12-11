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