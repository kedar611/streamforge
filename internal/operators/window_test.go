package operators

import (
	"testing"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/metrics"
	"github.com/streamforge/streamforge/internal/state"
)

func TestWindowBoundariesLateAcceptAndReject(t *testing.T) {
	base := int64(1767261600000)
	emit := newCaptureEmitter()
	counters := metrics.NewTaskMetrics()
	op := newOp(t, Config{OperatorID: "minute", OperatorType: "tumbling", Fn: "sum_count", SizeMs: 60000, AllowedLatenessMs: 10000}, emit, counters)

	ev := func(off int64, amount int64) *core.Event {
		return &core.Event{ID: "e", Key: "P", EventTimeMs: base + off*1000, Payload: payload(amount)}
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("on event: %v", err)
		}
	}
	must(op.OnEvent(0, ev(5, 100)))
	must(op.OnWatermark(base + 40000)) // 10:00:40; expiry 10:01:10 not reached
	must(op.OnEvent(0, ev(35, 300)))   // accepted late (behind watermark)
	if counters.Get("late_accepted") != 1 {
		t.Fatalf("late_accepted = %d, want 1", counters.Get("late_accepted"))
	}
	if len(emit.events) != 0 {
		t.Fatalf("window finalized too early")
	}
	must(op.OnWatermark(base + 80000)) // 10:01:20 >= expiry 10:01:10
	if len(emit.events) != 1 {
		t.Fatalf("expected 1 finalized window, got %d", len(emit.events))
	}
	got := emit.events[0]
	if got.EventTimeMs != base+59999 {
		t.Fatalf("result timestamp = %d, want window_end-1 (%d)", got.EventTimeMs, base+59999)
	}
	if !contains(string(got.Payload), `"sum_paise":400`) || !contains(string(got.Payload), `"count":2`) {
		t.Fatalf("unexpected aggregate payload: %s", string(got.Payload))
	}
	must(op.OnEvent(0, ev(30, 700))) // too late: window expired
	if counters.Get("late_rejected") != 1 {
		t.Fatalf("late_rejected = %d, want 1", counters.Get("late_rejected"))
	}
	if len(emit.side["late"]) != 1 || !contains(string(emit.side["late"][0].Payload), `"reason":"window_expired"`) {
		t.Fatalf("late side output missing or wrong: %+v", emit.side["late"])
	}
	if got := op.TranslateWatermark(base + 80000); got != base+80000-10001 {
		t.Fatalf("translated watermark = %d, want %d", got, base+80000-10001)
	}
	if got := op.TranslateWatermark(core.TerminalWatermark); got != core.TerminalWatermark {
		t.Fatalf("terminal watermark must pass through")
	}
}

func TestWindowSnapshotRestoreFlushesPendingTimers(t *testing.T) {
	base := int64(1767261600000)
	emit := newCaptureEmitter()
	counters := metrics.NewTaskMetrics()
	cfg := Config{OperatorID: "minute", OperatorType: "tumbling", Fn: "sum_count", SizeMs: 60000, AllowedLatenessMs: 10000}
	backend := state.NewMemoryBackend()
	op := newOpWithState(t, cfg, emit, counters, backend)
	if err := op.OnEvent(0, &core.Event{ID: "e", Key: "K", EventTimeMs: base + 5000, Payload: payload(250)}); err != nil {
		t.Fatal(err)
	}
	meta, err := op.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	// Keyed state survives restore in the same backend (as the runtime does).
	restored := newOpWithState(t, cfg, emit, counters, backend)
	if err := restored.Restore(meta); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if err := restored.OnWatermark(core.TerminalWatermark); err != nil {
		t.Fatalf("terminal flush: %v", err)
	}
	if len(emit.events) != 1 || !contains(string(emit.events[0].Payload), `"sum_paise":250`) {
		t.Fatalf("restored timer did not flush: %+v", emit.events)
	}
}

func TestFilterAndMapFunctions(t *testing.T) {
	emit := newCaptureEmitter()
	counters := metrics.NewTaskMetrics()
	filter := newOp(t, Config{OperatorID: "valid", OperatorType: "filter", Fn: "amount_ge_100000"}, emit, counters)
	_ = filter.OnEvent(0, &core.Event{ID: "low", Payload: payload(99999)})
	_ = filter.OnEvent(0, &core.Event{ID: "high", Payload: payload(100000)})
	if len(emit.events) != 1 || emit.events[0].ID != "high" {
		t.Fatalf("filter threshold incorrect: %+v", emit.events)
	}
	mapper := newOp(t, Config{OperatorID: "fee", OperatorType: "map", Fn: "add_fee_paise"}, emit, counters)
	ev := &core.Event{ID: "m", Key: "k", EventTimeMs: 5, Payload: payload(100000)}
	if err := mapper.OnEvent(0, ev); err != nil {
		t.Fatal(err)
	}
	out := emit.events[len(emit.events)-1]
	if out.ID != "m" || out.EventTimeMs != 5 || !contains(string(out.Payload), `"fee_paise":1000`) {
		t.Fatalf("map contract violated: %+v payload=%s", out, string(out.Payload))
	}
}
