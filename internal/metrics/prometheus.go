package metrics

import (
	"fmt"
	"io"
	"math"
	"sort"
)

// WritePrometheus writes the registry in Prometheus text exposition format.
func (r *Registry) WritePrometheus(w io.Writer) {
	type entry struct {
		k      metricKey
		labels map[string]string
	}
	r.mu.Lock()
	counters := make([]entry, 0, len(r.counters))
	for k := range r.counters {
		counters = append(counters, entry{k, r.labels[k]})
	}
	gauges := make([]entry, 0, len(r.gauges))
	for k := range r.gauges {
		gauges = append(gauges, entry{k, r.labels[k]})
	}
	hists := make([]entry, 0, len(r.histograms))
	for k := range r.histograms {
		hists = append(hists, entry{k, r.labels[k]})
	}
	counterVals := make(map[metricKey]float64, len(r.counters))
	for k, v := range r.counters {
		counterVals[k] = v
	}
	gaugeVals := make(map[metricKey]float64, len(r.gauges))
	for k, v := range r.gauges {
		gaugeVals[k] = v
	}
	histCopies := make(map[metricKey]Histogram, len(r.histograms))
	for k, h := range r.histograms {
		histCopies[k] = *h
	}
	r.mu.Unlock()

	sortEntries := func(es []entry) {
		sort.Slice(es, func(i, j int) bool {
			if es[i].k.name != es[j].k.name {
				return es[i].k.name < es[j].k.name
			}
			return es[i].k.labels < es[j].k.labels
		})
	}
	fmtVal := func(v float64) string {
		if math.IsNaN(v) {
			return "NaN"
		}
		if math.IsInf(v, 1) {
			return "+Inf"
		}
		if math.IsInf(v, -1) {
			return "-Inf"
		}
		return fmt.Sprintf("%g", v)
	}
	sortEntries(counters)
	for _, e := range counters {
		fmt.Fprintf(w, "%s%s %s\n", e.k.name, formatLabels(e.labels), fmtVal(counterVals[e.k]))
	}
	sortEntries(gauges)
	for _, e := range gauges {
		fmt.Fprintf(w, "%s%s %s\n", e.k.name, formatLabels(e.labels), fmtVal(gaugeVals[e.k]))
	}
	sortEntries(hists)
	for _, e := range hists {
		h := histCopies[e.k]
		for i, b := range h.Bounds {
			fmt.Fprintf(w, "%s_bucket%s %d\n", e.k.name, formatLabels(withExtra(e.labels, "le", fmt.Sprintf("%g", b))), h.Buckets[i])
		}
		fmt.Fprintf(w, "%s_bucket%s %d\n", e.k.name, formatLabels(withExtra(e.labels, "le", "+Inf")), h.Count)
		fmt.Fprintf(w, "%s_sum%s %s\n", e.k.name, formatLabels(e.labels), fmtVal(h.Sum))
		fmt.Fprintf(w, "%s_count%s %d\n", e.k.name, formatLabels(e.labels), h.Count)
	}
}

func withExtra(labels map[string]string, k, v string) map[string]string {
	out := cloneLabels(labels)
	out[k] = v
	return out
}
