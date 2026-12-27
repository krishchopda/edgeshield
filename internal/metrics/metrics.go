// Package metrics is a small, dependency-free Prometheus text-format registry
// (counters with labels, histograms, gauge functions).
package metrics

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

type collector interface{ write(io.Writer) }

// Registry holds collectors and renders them in exposition format.
type Registry struct {
	mu    sync.Mutex
	items []collector
}

func (r *Registry) add(c collector) {
	r.mu.Lock()
	r.items = append(r.items, c)
	r.mu.Unlock()
}

// Render renders all metrics.
func (r *Registry) Render(w io.Writer) {
	r.mu.Lock()
	items := append([]collector(nil), r.items...)
	r.mu.Unlock()
	for _, c := range items {
		c.write(w)
	}
}

// CounterVec is a counter partitioned by a single label.
type CounterVec struct {
	name, help, label string
	mu                sync.RWMutex
	m                 map[string]*atomic.Uint64
}

// NewCounterVec registers a labeled counter.
func (r *Registry) NewCounterVec(name, help, label string) *CounterVec {
	c := &CounterVec{name: name, help: help, label: label, m: make(map[string]*atomic.Uint64)}
	r.add(c)
	return c
}

// Inc increments the counter for value.
func (c *CounterVec) Inc(value string) {
	c.mu.RLock()
	v, ok := c.m[value]
	c.mu.RUnlock()
	if !ok {
		c.mu.Lock()
		if v, ok = c.m[value]; !ok {
			v = new(atomic.Uint64)
			c.m[value] = v
		}
		c.mu.Unlock()
	}
	v.Add(1)
}

// Get returns the current count for value.
func (c *CounterVec) Get(value string) uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if v, ok := c.m[value]; ok {
		return v.Load()
	}
	return 0
}

func (c *CounterVec) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", c.name, c.help, c.name)
	c.mu.RLock()
	keys := make([]string, 0, len(c.m))
	for k := range c.m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(w, "%s{%s=%q} %d\n", c.name, c.label, k, c.m[k].Load())
	}
	c.mu.RUnlock()
}

// Histogram tracks a distribution of observations (seconds).
type Histogram struct {
	name, help string
	bounds     []float64
	counts     []atomic.Uint64 // len(bounds)+1, last is +Inf
	count      atomic.Uint64
	sumBits    atomic.Uint64
}

// DefBuckets are latency buckets from 0.5ms to 5s.
var DefBuckets = []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5}

// NewHistogram registers a histogram.
func (r *Registry) NewHistogram(name, help string, bounds []float64) *Histogram {
	h := &Histogram{name: name, help: help, bounds: bounds, counts: make([]atomic.Uint64, len(bounds)+1)}
	r.add(h)
	return h
}

// Observe records v.
func (h *Histogram) Observe(v float64) {
	i := sort.SearchFloat64s(h.bounds, v)
	h.counts[i].Add(1)
	h.count.Add(1)
	for {
		old := h.sumBits.Load()
		if h.sumBits.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

func (h *Histogram) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", h.name, h.help, h.name)
	var cum uint64
	for i, b := range h.bounds {
		cum += h.counts[i].Load()
		fmt.Fprintf(w, "%s_bucket{le=\"%s\"} %d\n", h.name, trimFloat(b), cum)
	}
	cum += h.counts[len(h.bounds)].Load()
	fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n", h.name, cum)
	fmt.Fprintf(w, "%s_sum %g\n%s_count %d\n", h.name, math.Float64frombits(h.sumBits.Load()), h.name, h.count.Load())
}

func trimFloat(f float64) string {
	s := fmt.Sprintf("%f", f)
	s = strings.TrimRight(s, "0")
	return strings.TrimSuffix(s, ".")
}

type gaugeFunc struct {
	name, help string
	fn         func() float64
}

// NewGaugeFunc registers a gauge computed at scrape time.
func (r *Registry) NewGaugeFunc(name, help string, fn func() float64) {
	r.add(&gaugeFunc{name: name, help: help, fn: fn})
}

func (g *gaugeFunc) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", g.name, g.help, g.name, g.name, g.fn())
}
