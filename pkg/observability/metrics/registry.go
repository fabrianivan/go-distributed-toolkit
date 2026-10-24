package metrics

import (
	"sort"
	"sync"
	"sync/atomic"
)

type Counter struct {
	val atomic.Uint64
}

func (c *Counter) Inc() {
	c.val.Add(1)
}

func (c *Counter) Add(delta uint64) {
	c.val.Add(delta)
}

func (c *Counter) Value() uint64 {
	return c.val.Load()
}

type Gauge struct {
	val atomic.Int64
}

func (g *Gauge) Set(val int64) {
	g.val.Store(val)
}

func (g *Gauge) Value() int64 {
	return g.val.Load()
}

type Histogram struct {
	mu      sync.Mutex
	samples []float64
}

func (h *Histogram) Observe(val float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.samples = append(h.samples, val)
}

func (h *Histogram) Percentile(p float64) float64 {
	h.mu.Lock()
	defer h.mu.Unlock()

	if len(h.samples) == 0 {
		return 0
	}

	copied := make([]float64, len(h.samples))
	copy(copied, h.samples)
	sort.Float64s(copied)

	idx := int(float64(len(copied)) * (p / 100.0))
	if idx >= len(copied) {
		idx = len(copied) - 1
	}
	return copied[idx]
}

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

func (r *Registry) Counter(name string) *Counter {
	r.mu.Lock()
	defer r.mu.Unlock()

	if c, ok := r.counters[name]; ok {
		return c
	}
	c := &Counter{}
	r.counters[name] = c
	return c
}

func (r *Registry) Histogram(name string) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()

	if h, ok := r.histograms[name]; ok {
		return h
	}
	h := &Histogram{}
	r.histograms[name] = h
	return h
}
