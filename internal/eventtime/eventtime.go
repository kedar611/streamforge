// Package eventtime implements watermark tracking, event-time window bounds and timers
// (Blueprint Pages 10 and 11).
package eventtime

import (
	"container/heap"
	"math"

	"github.com/streamforge/streamforge/internal/core"
)

// WatermarkTracker implements the per-partition watermark rule:
//
//	watermark = max(previous watermark, max event time observed - outOfOrderBound)
//
// A finished partition advances to the terminal watermark.
type WatermarkTracker struct {
	OutOfOrderMs int64
	MaxSeenMs    int64
	WatermarkMs  int64
	Finished     bool
}

func NewWatermarkTracker(outOfOrderMs int64) *WatermarkTracker {
	if outOfOrderMs < 0 {
		outOfOrderMs = 0
	}
	return &WatermarkTracker{OutOfOrderMs: outOfOrderMs, MaxSeenMs: core.NoWatermark, WatermarkMs: core.NoWatermark}
}

// Restore rebuilds the tracker from a snapshot.
func (w *WatermarkTracker) Restore(maxSeen, watermark int64, finished bool) {
	w.MaxSeenMs = maxSeen
	w.WatermarkMs = watermark
	w.Finished = finished
}

// Observe records an event timestamp and returns the new monotonic watermark.
func (w *WatermarkTracker) Observe(ts int64) int64 {
	if w.Finished {
		return core.TerminalWatermark
	}
	if ts > w.MaxSeenMs {
		w.MaxSeenMs = ts
	}
	if w.MaxSeenMs != core.NoWatermark {
		candidate := w.MaxSeenMs - w.OutOfOrderMs
		if w.WatermarkMs == core.NoWatermark || candidate > w.WatermarkMs {
			w.WatermarkMs = candidate
		}
	}
	return w.WatermarkMs
}

// Advance recomputes the watermark from the maximum observed timestamp without a new
// record (used by periodic publication in live/follow mode).
func (w *WatermarkTracker) Advance() int64 {
	if w.Finished {
		return core.TerminalWatermark
	}
	if w.MaxSeenMs != core.NoWatermark {
		candidate := w.MaxSeenMs - w.OutOfOrderMs
		if w.WatermarkMs == core.NoWatermark || candidate > w.WatermarkMs {
			w.WatermarkMs = candidate
		}
	}
	return w.WatermarkMs
}

// MarkFinished advances the watermark to the terminal value.
func (w *WatermarkTracker) MarkFinished() int64 {
	w.Finished = true
	w.WatermarkMs = core.TerminalWatermark
	return w.WatermarkMs
}

// Current returns the current watermark value.
func (w *WatermarkTracker) Current() int64 {
	if w.Finished {
		return core.TerminalWatermark
	}
	return w.WatermarkMs
}

// CombineWatermarks returns the minimum watermark across active inputs.
// NoWatermark acts as minus infinity, TerminalWatermark as plus infinity.
func CombineWatermarks(values []int64) int64 {
	if len(values) == 0 {
		return core.NoWatermark
	}
	min := values[0]
	for _, v := range values[1:] {
		if v < min {
			min = v
		}
	}
	return min
}

// FloorDiv returns floor(a / b) for b > 0, including negative a.
func FloorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// WindowStart returns the inclusive start of the tumbling window containing ts.
func WindowStart(ts, sizeMs int64) int64 {
	return FloorDiv(ts, sizeMs) * sizeMs
}

// WindowEnd returns the exclusive end of the tumbling window starting at start.
func WindowEnd(start, sizeMs int64) int64 {
	return start + sizeMs
}

// Expiry returns the time at which a window is finalized: end + allowed lateness.
func Expiry(windowEnd, allowedLatenessMs int64) int64 {
	if allowedLatenessMs < 0 {
		allowedLatenessMs = 0
	}
	if windowEnd > math.MaxInt64-allowedLatenessMs {
		return math.MaxInt64
	}
	return windowEnd + allowedLatenessMs
}

// Timer is an event-time timer owned by an operator. Ordering is deterministic:
// (ExpiryMs, Key, WindowStart, ID).
type Timer struct {
	ExpiryMs    int64  `json:"expiry_ms"`
	Key         string `json:"key"`
	WindowStart int64  `json:"window_start"`
	ID          string `json:"id"`
}

// TimerHeap is a min-heap of timers.
type TimerHeap []Timer

func (h TimerHeap) Len() int { return len(h) }
func (h TimerHeap) Less(i, j int) bool {
	if h[i].ExpiryMs != h[j].ExpiryMs {
		return h[i].ExpiryMs < h[j].ExpiryMs
	}
	if h[i].Key != h[j].Key {
		return h[i].Key < h[j].Key
	}
	if h[i].WindowStart != h[j].WindowStart {
		return h[i].WindowStart < h[j].WindowStart
	}
	return h[i].ID < h[j].ID
}
func (h TimerHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *TimerHeap) Push(x any)   { *h = append(*h, x.(Timer)) }
func (h *TimerHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// PushTimer inserts a timer into the heap.
func (h *TimerHeap) PushTimer(t Timer) {
	heap.Push(h, t)
}

// Peek returns the earliest timer without removing it.
func (h *TimerHeap) Peek() (Timer, bool) {
	if len(*h) == 0 {
		return Timer{}, false
	}
	return (*h)[0], true
}

// PopDue removes and returns all timers with ExpiryMs <= watermark in deterministic order.
// When watermark == core.TerminalWatermark every remaining timer is due.
func (h *TimerHeap) PopDue(watermark int64) []Timer {
	var due []Timer
	for len(*h) > 0 {
		top := (*h)[0]
		if watermark != core.TerminalWatermark && top.ExpiryMs > watermark {
			break
		}
		due = append(due, heap.Pop(h).(Timer))
	}
	return due
}

// PopMatching removes a specific timer (used when an accumulator is deleted early).
func (h *TimerHeap) PopMatching(expiry int64, key string, windowStart int64) bool {
	for i, t := range *h {
		if t.ExpiryMs == expiry && t.Key == key && t.WindowStart == windowStart {
			heap.Remove(h, i)
			return true
		}
	}
	return false
}

// SortTimers returns a deterministically sorted copy of timers (for tests/debugging).
func SortTimers(timers []Timer) []Timer {
	out := make([]Timer, len(timers))
	copy(out, timers)
	heap.Init((*TimerHeap)(&out))
	sorted := make([]Timer, 0, len(out))
	for len(out) > 0 {
		sorted = append(sorted, heap.Pop((*TimerHeap)(&out)).(Timer))
	}
	return sorted
}
