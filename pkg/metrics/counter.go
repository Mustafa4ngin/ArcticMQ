package metrics

import (
	"sync/atomic"
)

type Counter struct {
	name  string
	value int64
	tags  map[string]string
}

func NewCounter(name string, tags map[string]string) *Counter {
	if tags == nil {
		tags = make(map[string]string)
	}
	return &Counter{
		name: name,
		tags: tags,
	}
}

func (c *Counter) Inc() {
	atomic.AddInt64(&c.value, 1)
}

func (c *Counter) Add(delta int64) {
	atomic.AddInt64(&c.value, delta)
}

func (c *Counter) Value() int64 {
	return atomic.LoadInt64(&c.value)
}

func (c *Counter) Reset() {
	atomic.StoreInt64(&c.value, 0)
}

func (c *Counter) Name() string {
	return c.name
}

func (c *Counter) Tags() map[string]string {
	result := make(map[string]string, len(c.tags))
	for k, v := range c.tags {
		result[k] = v
	}
	return result
}

type Gauge struct {
	name  string
	value int64
	tags  map[string]string
}

func NewGauge(name string, tags map[string]string) *Gauge {
	if tags == nil {
		tags = make(map[string]string)
	}
	return &Gauge{
		name: name,
		tags: tags,
	}
}

func (g *Gauge) Set(val int64) {
	atomic.StoreInt64(&g.value, val)
}

func (g *Gauge) Inc() {
	atomic.AddInt64(&g.value, 1)
}

func (g *Gauge) Dec() {
	atomic.AddInt64(&g.value, -1)
}

func (g *Gauge) Add(delta int64) {
	atomic.AddInt64(&g.value, delta)
}

func (g *Gauge) Value() int64 {
	return atomic.LoadInt64(&g.value)
}

func (g *Gauge) Name() string {
	return g.name
}

func (g *Gauge) Tags() map[string]string {
	result := make(map[string]string, len(g.tags))
	for k, v := range g.tags {
		result[k] = v
	}
	return result
}