package eventtime

import (
	"testing"

	"github.com/streamforge/streamforge/internal/core"
)

func TestWatermarkTracker(t *testing.T) {
	w := NewWatermarkTracker(10000)
	if w.Current() != core.NoWatermark {
		t.Fatalf("initial watermark should be NoWatermark")
	}
	w.Observe(100000)
	if got := w.Current(); got != 90000 {
		t.Fatalf("watermark = %d, want 90000", got)
	}
	w.Observe(95000) // out of order within bound: watermark must stay monotonic
	if got := w.Current(); got != 90000 {
		t.Fatalf("watermark regressed: %d", got)
	}
	w.Observe(120000)
	if got := w.Current(); got != 110000 {
		t.Fatalf("watermark = %d, want 110000", got)
	}
	if got := w.MarkFinished(); got != core.TerminalWatermark {
		t.Fatalf("finished watermark = %d, want terminal", got)
	}
}

func TestWindowBoundsAndTimers(t *testing.T) {
	base := int64(1767261600000) // 10:00:00Z
	if got := WindowStart(base+59999, 60000); got != base {
		t.Fatalf("window start = %d, want %d", got, base)
	}
	if got := WindowStart(base+60000, 60000); got != base+60000 {
		t.Fatalf("exclusive boundary: start = %d, want %d", got, base+60000)
	}
	if got := Expiry(base+60000, 10000); got != base+70000 {
		t.Fatalf("expiry = %d, want %d", got, base+70000)
	}
	var h TimerHeap
	h.PushTimer(Timer{ExpiryMs: 20, Key: "b", WindowStart: 0, ID: "b"})
	h.PushTimer(Timer{ExpiryMs: 10, Key: "z", WindowStart: 0, ID: "z"})
	h.PushTimer(Timer{ExpiryMs: 10, Key: "a", WindowStart: 0, ID: "a"})
	h.PushTimer(Timer{ExpiryMs: 30, Key: "c", WindowStart: 0, ID: "c"})
	due := h.PopDue(10)
	if len(due) != 2 || due[0].Key != "a" || due[1].Key != "z" {
		t.Fatalf("deterministic timer order violated: %+v", due)
	}
	all := h.PopDue(core.TerminalWatermark)
	if len(all) != 2 || all[0].ExpiryMs != 20 {
		t.Fatalf("terminal flush failed: %+v", all)
	}
}
