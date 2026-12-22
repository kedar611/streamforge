package operators

import (
	"testing"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/metrics"
	"github.com/streamforge/streamforge/internal/state"
)

type captureEmitter struct {
	events     []*core.Event
	side       map[string][]*core.Event
	watermarks []int64
	barriers   []uint64
	ends       int
}

func newCaptureEmitter() *captureEmitter {
	return &captureEmitter{side: map[string][]*core.Event{}}
}

func (e *captureEmitter) EmitEvent(ev *core.Event) error {
	e.events = append(e.events, ev)
	return nil
}
func (e *captureEmitter) EmitSide(stream string, ev *core.Event) error {
	e.side[stream] = append(e.side[stream], ev)
	return nil
}
func (e *captureEmitter) EmitWatermark(wm int64) error {
	e.watermarks = append(e.watermarks, wm)
	return nil
}
func (e *captureEmitter) EmitBarrier(cp uint64) error {
	e.barriers = append(e.barriers, cp)
	return nil
}
func (e *captureEmitter) EmitEnd() error {
	e.ends++
	return nil
}

func payload(amount int64) []byte {
	return []byte(`{"order_id":"o1","product":"P","amount_paise":` + itoa(amount) + `}`)
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var b [24]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func newOp(t *testing.T, cfg Config, emit *captureEmitter, counters *metrics.TaskMetrics) core.Operator {
	t.Helper()
	return newOpWithState(t, cfg, emit, counters, state.NewMemoryBackend())
}

func newOpWithState(t *testing.T, cfg Config, emit *captureEmitter, counters *metrics.TaskMetrics, backend *state.MemoryBackend) core.Operator {
	t.Helper()
	op, err := New(cfg, "job", "task", 1, backend, emit, counters)
	if err != nil {
		t.Fatalf("new operator: %v", err)
	}
	ctx := &core.OperatorContext{
		JobID: "job", OperatorID: cfg.OperatorID, TaskID: "task", Parallelism: 1,
		State: backend, Emit: emit, Counters: counters,
	}
	if err := op.Open(ctx); err != nil {
		t.Fatalf("open: %v", err)
	}
	return op
}
