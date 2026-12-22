// Package metrics implements counters, gauges and histograms with Prometheus exposition
// (Blueprint Page 20).
package metrics

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// TaskMetrics is a lightweight thread-safe counter/gauge bag owned by one task.
// It implements core.Counters.
type TaskMetrics struct {
	mu       sync.Mutex
	counters map[string]int64
	gauges   map[string]int64
}

func NewTaskMetrics() *TaskMetrics {
	return &TaskMetrics{counters: map[string]int64{}, gauges: map[string]int64{}}
}

func (m *TaskMetrics) Add(name string, delta int64) {
	m.mu.Lock()
	m.counters[name] += delta
	m.mu.Unlock()
}

func (m *TaskMetrics) Set(name string, v int64) {
	m.mu.Lock()
	m.gauges[name] = v
	m.mu.Unlock()
}

func (m *TaskMetrics) Get(name string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.counters[name]
}

// Snapshot returns copies of counters and gauges.
func (m *TaskMetrics) Snapshot() (map[string]int64, map[string]int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := make(map[string]int64, len(m.counters))
	for k, v := range m.counters {
		c[k] = v
	}
	g := make(map[string]int64, len(m.gauges))
	for k, v := range m.gauges {
		g[k] = v
	}
	return c, g
}

// Merge adds another snapshot into this task metrics.
func (m *TaskMetrics) Merge(counters, gauges map[string]int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, v := range counters {
		m.counters[k] += v
	}
	for k, v := range gauges {
		m.gauges[k] = v
	}
}

// Histogram is a simple fixed-bucket histogram.
type Histogram struct {
	Bounds  []float64
	Buckets []uint64
	Count   uint64
	Sum     float64
}

func newHistogram() *Histogram {
	return &Histogram{
		Bounds:  []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000},
		Buckets: make([]uint64, 13),
	}
}

func (h *Histogram) Observe(v float64) {
	h.Count++
	h.Sum += v
	for i, b := range h.Bounds {
		if v <= b {
			h.Buckets[i]++
		}
	}
}

type metricKey struct {
	name   string
	labels string
}

// Registry stores labeled counters, gauges and histograms.
type Registry struct {
	mu         sync.Mutex
	counters   map[metricKey]float64
	gauges     map[metricKey]float64
	histograms map[metricKey]*Histogram
	labels     map[metricKey]map[string]string
}

func NewRegistry() *Registry {
	return &Registry{
		counters:   map[metricKey]float64{},
		gauges:     map[metricKey]float64{},
		histograms: map[metricKey]*Histogram{},
		labels:     map[metricKey]map[string]string{},
	}
}

func canonicalLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+labels[k])
	}
	return strings.Join(parts, ",")
}

func cloneLabels(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		out[k] = v
	}
	return out
}

func (r *Registry) key(name string, labels map[string]string) metricKey {
	k := metricKey{name: name, labels: canonicalLabels(labels)}
	r.mu.Lock()
	if len(labels) > 0 {
		if _, ok := r.labels[k]; !ok {
			r.labels[k] = cloneLabels(labels)
		}
	}
	r.mu.Unlock()
	return k
}

func (r *Registry) CounterAdd(name string, labels map[string]string, delta float64) {
	k := r.key(name, labels)
	r.mu.Lock()
	r.counters[k] += delta
	r.mu.Unlock()
}

func (r *Registry) GaugeSet(name string, labels map[string]string, v float64) {
	k := r.key(name, labels)
	r.mu.Lock()
	r.gauges[k] = v
	r.mu.Unlock()
}

func (r *Registry) Observe(name string, labels map[string]string, v float64) {
	k := r.key(name, labels)
	r.mu.Lock()
	h, ok := r.histograms[k]
	if !ok {
		h = newHistogram()
		r.histograms[k] = h
	}
	h.Observe(v)
	r.mu.Unlock()
}

func (r *Registry) ObserveDuration(name string, labels map[string]string, d time.Duration) {
	r.Observe(name, labels, float64(d)/float64(time.Millisecond))
}

func formatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		v := strings.ReplaceAll(labels[k], "\\", "\\\\")
		v = strings.ReplaceAll(v, "\"", "\\\"")
		v = strings.ReplaceAll(v, "\n", "\\n")
		parts = append(parts, fmt.Sprintf("%s=\"%s\"", k, v))
	}
	return "{" + strings.Join(parts, ",") + "}"
}
