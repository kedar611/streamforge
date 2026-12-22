package oracle

import (
	"container/heap"
	"encoding/json"
	"fmt"
	"math"
	"sort"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/graph"
)

type oeExpiry struct {
	expireAt int64
	key      string
	side     int
	eventID  string
}

type oeExpiries []oeExpiry

func (h oeExpiries) Len() int { return len(h) }
func (h oeExpiries) Less(i, j int) bool {
	if h[i].expireAt != h[j].expireAt {
		return h[i].expireAt < h[j].expireAt
	}
	if h[i].key != h[j].key {
		return h[i].key < h[j].key
	}
	if h[i].side != h[j].side {
		return h[i].side < h[j].side
	}
	return h[i].eventID < h[j].eventID
}
func (h oeExpiries) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *oeExpiries) Push(x any)   { *h = append(*h, x.(oeExpiry)) }
func (h *oeExpiries) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func fnv1a64(data []byte) uint64 {
	const offset = 14695981039346656037
	const prime = 1099511628211
	h := uint64(offset)
	for _, b := range data {
		h ^= uint64(b)
		h *= prime
	}
	return h
}

func absDiff(a, b int64) int64 {
	if a >= b {
		d := a - b
		if d < 0 {
			return math.MaxInt64
		}
		return d
	}
	d := b - a
	if d < 0 {
		return math.MaxInt64
	}
	return d
}

// ComputeJoin independently computes all matching left/right pairs within the interval.
func ComputeJoin(spec *graph.JobSpec, op graph.OperatorSpec, leftChain, rightChain []ChainOp, leftSrc, rightSrc graph.SourceSpec) ([]core.OutputRecord, error) {
	leftFeeds, err := loadSourcePartitions(spec, leftSrc)
	if err != nil {
		return nil, err
	}
	rightFeeds, err := loadSourcePartitions(spec, rightSrc)
	if err != nil {
		return nil, err
	}
	feeds := append(append([]*partitionFeed{}, leftFeeds...), rightFeeds...)
	buffers := [2]map[string][]*oeEvent{{}, {}}
	var expiries oeExpiries
	combinedWM := noWatermark
	var out []core.OutputRecord

	evict := func(wm int64) {
		for len(expiries) > 0 {
			top := expiries[0]
			if wm != terminalWatermark && top.expireAt >= wm {
				break
			}
			heap.Pop(&expiries)
			list := buffers[top.side][top.key]
			filtered := list[:0]
			for _, rec := range list {
				if rec.ID != top.eventID {
					filtered = append(filtered, rec)
				}
			}
			if len(filtered) == 0 {
				delete(buffers[top.side], top.key)
			} else {
				buffers[top.side][top.key] = filtered
			}
		}
	}

	order := interleavedFeeds(feeds)
	for _, fi := range order {
		f := feeds[fi]
		ev := f.events[f.next]
		f.next++
		side := 0
		chain := leftChain
		if fi >= len(leftFeeds) {
			side = 1
			chain = rightChain
		}
		if kev, keep := applyChain(chain, ev); keep && kev.Key != "" {
			tooLate := false
			if combinedWM != noWatermark {
				cutoff := combinedWM - op.GraceMs
				if combinedWM < math.MinInt64+op.GraceMs {
					cutoff = math.MinInt64
				}
				if kev.EventTimeMs < cutoff {
					tooLate = true
				}
			}
			if !tooLate {
				opp := 1 - side
				for _, other := range buffers[opp][kev.Key] {
					if d := absDiff(kev.EventTimeMs, other.EventTimeMs); d <= op.IntervalMs {
						if side == 0 {
							out = append(out, joinOutputRecord(spec, op, kev.Key, kev, other, d))
						} else {
							out = append(out, joinOutputRecord(spec, op, kev.Key, other, kev, d))
						}
					}
				}
				buffers[side][kev.Key] = append(buffers[side][kev.Key], kev)
				expireAt := kev.EventTimeMs + op.IntervalMs + op.GraceMs
				if kev.EventTimeMs > math.MaxInt64-op.IntervalMs-op.GraceMs {
					expireAt = math.MaxInt64
				}
				heap.Push(&expiries, oeExpiry{expireAt: expireAt, key: kev.Key, side: side, eventID: kev.ID})
			}
		}
		f.advanceWM(ev.EventTimeMs)
		newWM := combinedWatermark(feeds)
		if newWM > combinedWM {
			combinedWM = newWM
			evict(combinedWM)
		}
	}
	evict(terminalWatermark)

	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func joinOutputRecord(spec *graph.JobSpec, op graph.OperatorSpec, key string, left, right *oeEvent, diff int64) core.OutputRecord {
	seed := fmt.Sprintf("%s|%s|%s|%s", spec.Job, op.ID, left.ID, right.ID)
	pairID := fmt.Sprintf("%016x", fnv1a64([]byte(seed)))
	outID := fmt.Sprintf("%s/%s/%s", spec.Job, op.ID, pairID)
	maxTs := left.EventTimeMs
	if right.EventTimeMs > maxTs {
		maxTs = right.EventTimeMs
	}
	payload := map[string]any{
		"id":                  outID,
		"job_id":              spec.Job,
		"operator_id":         op.ID,
		"join_key":            key,
		"left_id":             left.ID,
		"right_id":            right.ID,
		"left_event_time_ms":  left.EventTimeMs,
		"right_event_time_ms": right.EventTimeMs,
		"event_time_ms":       maxTs,
		"time_diff_ms":        diff,
		"left_payload":        json.RawMessage(left.PayloadRaw),
		"right_payload":       json.RawMessage(right.PayloadRaw),
	}
	b, _ := json.Marshal(payload)
	return core.OutputRecord{ID: outID, Key: key, EventTimeMs: maxTs, Payload: b}
}
