package operators

import (
	"testing"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/metrics"
)

func TestJoinIntervalOneToManyExpiryAndLate(t *testing.T) {
	base := int64(1767261600000)
	emit := newCaptureEmitter()
	counters := metrics.NewTaskMetrics()
	op := newOp(t, Config{OperatorID: "join", OperatorType: "join", IntervalMs: 120000, GraceMs: 10000}, emit, counters)
	mk := func(id, key string, off int64) *core.Event {
		return &core.Event{ID: id, Key: key, EventTimeMs: base + off*1000, Payload: []byte(`{"order_id":"` + key + `"}`)}
	}
	// Right arrives before left; match emitted when left arrives.
	if err := op.OnEvent(1, mk("A-r", "A", 35)); err != nil {
		t.Fatal(err)
	}
	if len(emit.events) != 0 {
		t.Fatalf("no match expected yet")
	}
	if err := op.OnEvent(0, mk("A-l", "A", 5)); err != nil {
		t.Fatal(err)
	}
	if len(emit.events) != 1 || !contains(string(emit.events[0].Payload), `"time_diff_ms":30000`) {
		t.Fatalf("expected A match with 30s diff, got %+v", emit.events)
	}
	// One-to-many: one left matches two rights within interval.
	_ = op.OnEvent(0, mk("X-l", "X", 0))
	_ = op.OnEvent(1, mk("X-r1", "X", 1))
	_ = op.OnEvent(1, mk("X-r2", "X", 2))
	if len(emit.events) != 3 {
		t.Fatalf("one-to-many failed: %d events", len(emit.events))
	}
	// Different keys never match; outside interval never match.
	_ = op.OnEvent(0, mk("B-l", "B", 0))
	_ = op.OnEvent(1, mk("C-r", "C", 15))
	_ = op.OnEvent(0, mk("D-l", "D", 0))
	_ = op.OnEvent(1, mk("D-r", "D", 300))
	if len(emit.events) != 3 {
		t.Fatalf("unexpected match for B/C or D pair: %d", len(emit.events))
	}
	// Eviction: watermark beyond ts + interval + grace drops buffered record.
	_ = op.OnEvent(0, mk("E-l", "E", 0))
	_ = op.OnWatermark(base + 130001) // > 0 + 120000 + 10000
	_ = op.OnEvent(1, mk("E-r", "E", 30))
	if len(emit.events) != 3 {
		t.Fatalf("expired record should have been evicted, got %d matches", len(emit.events))
	}
	// Late rejection: timestamp behind combined watermark - grace.
	_ = op.OnEvent(0, mk("F-l", "F", 10))
	if counters.Get("late_rejected") < 1 || len(emit.side["late"]) < 1 {
		t.Fatalf("late join record was not rejected to late side output")
	}
	// Deterministic pair IDs: same inputs produce the same output ID.
	emit2 := newCaptureEmitter()
	op2 := newOp(t, Config{OperatorID: "join", OperatorType: "join", IntervalMs: 120000, GraceMs: 10000}, emit2, metrics.NewTaskMetrics())
	_ = op2.OnEvent(1, mk("A-r", "A", 35))
	_ = op2.OnEvent(0, mk("A-l", "A", 5))
	if len(emit2.events) != 1 || emit2.events[0].ID != emit.events[0].ID {
		t.Fatalf("pair ID not deterministic: %q vs %q", emit2.events[0].ID, emit.events[0].ID)
	}
}
