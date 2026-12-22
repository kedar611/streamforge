package core

import "github.com/streamforge/streamforge/internal/state"

// Counters is a minimal metric sink passed to operators (late accepted/rejected, rejects, ...).
type Counters interface {
	Add(name string, delta int64)
}

// Emitter is the ordered output interface given to tasks/operators.
// EmitEvent routes on the logical "main" stream; EmitSide routes on a side stream
// ("late" or "reject"); EmitWatermark/EmitBarrier/EmitEnd broadcast to every outgoing edge.
type Emitter interface {
	EmitEvent(ev *Event) error
	EmitSide(stream string, ev *Event) error
	EmitWatermark(wm int64) error
	EmitBarrier(checkpoint uint64) error
	EmitEnd() error
}

// OperatorContext gives an operator access to its identity, state backend and emitter.
type OperatorContext struct {
	JobID       string
	OperatorID  string
	TaskID      string
	Parallelism int
	State       state.StateBackend
	Emit        Emitter
	Counters    Counters
}

// Operator is the single-goroutine task contract (Blueprint Page 08):
// Open, OnEvent, OnWatermark, Snapshot, Restore, Close.
// Two-input operators (join) receive a port ID: 0 = left input, 1 = right input.
type Operator interface {
	Open(ctx *OperatorContext) error
	// OnEvent processes one input record on the given input port.
	OnEvent(port int, ev *Event) error
	// OnWatermark is called when the task-level watermark (the minimum across all
	// active input channels) advances. The operator must emit any due timer results
	// before returning; the runtime forwards the translated watermark afterwards.
	OnWatermark(wm int64) error
	// TranslateWatermark maps the task-level input watermark to the outgoing watermark.
	// Operators with timers (tumbling window, join) conservatively hold back progress.
	TranslateWatermark(wm int64) int64
	// Snapshot serializes operator metadata (e.g. timer heap). Keyed state lives in
	// the StateBackend and is snapshotted by the runtime.
	Snapshot() ([]byte, error)
	// Restore loads metadata previously produced by Snapshot.
	Restore(meta []byte) error
	Close() error
}
