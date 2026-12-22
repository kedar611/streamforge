package oracle

import (
	"container/heap"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/graph"
)

type oracleAcc struct {
	key   string
	start int64
	sum   int64
	count int64
	min   int64
	max   int64
}

type winTimer struct {
	expiry int64
	key    string
	start  int64
}

type winTimers []winTimer

func (h winTimers) Len() int { return len(h) }
func (h winTimers) Less(i, j int) bool {
	if h[i].expiry != h[j].expiry {
		return h[i].expiry < h[j].expiry
	}
	if h[i].key != h[j].key {
		return h[i].key < h[j].key
	}
	return h[i].start < h[j].start
}
func (h winTimers) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *winTimers) Push(x any)   { *h = append(*h, x.(winTimer)) }
func (h *winTimers) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// ComputeWindow independently computes final-only tumbling window aggregates.
func ComputeWindow(spec *graph.JobSpec, op graph.OperatorSpec, chain []ChainOp, src graph.SourceSpec) ([]core.OutputRecord, error) {
	feeds, err := loadSourcePartitions(spec, src)
	if err != nil {
		return nil, err
	}
	size := op.SizeMs
	grace := op.AllowedLatenessMs
	valueField := op.ValueField
	if valueField == "" {
		valueField = "amount_paise"
	}
	accs := map[string]*oracleAcc{}
	timerSet := map[string]bool{}
	var timers winTimers
	combinedWM := noWatermark
	var out []core.OutputRecord

	emitDue := func(wm int64) {
		for len(timers) > 0 {
			top := timers[0]
			if wm != terminalWatermark && top.expiry > wm {
				break
			}
			heap.Pop(&timers)
			id := fmt.Sprintf("%s|%d", top.key, top.start)
			delete(timerSet, id)
			acc, ok := accs[id]
			if !ok {
				continue
			}
			delete(accs, id)
			out = append(out, windowOutputRecord(spec, op, acc))
		}
	}

	order := interleavedFeeds(feeds)
	for _, fi := range order {
		f := feeds[fi]
		ev := f.events[f.next]
		f.next++

		// Process the record using the watermark state before this record.
		if kev, keep := applyChain(chain, ev); keep && kev.Key != "" {
			start := floorDiv(kev.EventTimeMs, size) * size
			end := start + size
			expiry := end + grace
			expired := combinedWM != noWatermark && combinedWM >= expiry
			if !expired {
				if val, err := intField(kev.Payload, valueField); err == nil {
					id := fmt.Sprintf("%s|%d", kev.Key, start)
					acc := accs[id]
					if acc == nil {
						acc = &oracleAcc{key: kev.Key, start: start, min: val, max: val}
						accs[id] = acc
					}
					acc.sum += val
					acc.count++
					if val < acc.min {
						acc.min = val
					}
					if val > acc.max {
						acc.max = val
					}
					if !timerSet[id] {
						timerSet[id] = true
						heap.Push(&timers, winTimer{expiry: expiry, key: kev.Key, start: start})
					}
				}
			}
		}

		// Advance the per-partition watermark after the record, then fire due timers.
		f.advanceWM(ev.EventTimeMs)
		newWM := combinedWatermark(feeds)
		if newWM > combinedWM {
			combinedWM = newWM
			emitDue(combinedWM)
		}
	}
	// Terminal watermark: flush every remaining window.
	for _, f := range feeds {
		f.finished = true
	}
	emitDue(terminalWatermark)

	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func windowOutputRecord(spec *graph.JobSpec, op graph.OperatorSpec, acc *oracleAcc) core.OutputRecord {
	start := acc.start
	end := start + op.SizeMs
	id := fmt.Sprintf("%s/%s/%s/%d", spec.Job, op.ID, acc.key, start)
	var avg int64
	if acc.count > 0 {
		avg = acc.sum / acc.count
	}
	payload := map[string]any{
		"id":              id,
		"job_id":          spec.Job,
		"operator_id":     op.ID,
		"key":             acc.key,
		"sum_paise":       acc.sum,
		"count":           acc.count,
		"avg_paise":       avg,
		"min_paise":       acc.min,
		"max_paise":       acc.max,
		"window_start_ms": start,
		"window_end_ms":   end,
		"window_start":    time.UnixMilli(start).UTC().Format(time.RFC3339),
		"window_end":      time.UnixMilli(end).UTC().Format(time.RFC3339),
	}
	b, _ := json.Marshal(payload)
	return core.OutputRecord{ID: id, Key: acc.key, EventTimeMs: end - 1, Payload: b}
}
