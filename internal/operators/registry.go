// Package operators implements the registered transformation functions and stateful
// operators (Blueprint Pages 09, 10, 11 and 12).
package operators

import (
	"fmt"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/state"
)

// Config is the per-task operator configuration stored in the physical plan.
type Config struct {
	OperatorID        string `json:"operator_id"`
	OperatorType      string `json:"operator_type"` // filter | map | tumbling | join
	Fn                string `json:"fn,omitempty"`
	KeyField          string `json:"key_field,omitempty"`
	ValueField        string `json:"value_field,omitempty"`
	SizeMs            int64  `json:"size_ms,omitempty"`
	AllowedLatenessMs int64  `json:"allowed_lateness_ms,omitempty"`
	IntervalMs        int64  `json:"interval_ms,omitempty"`
	GraceMs           int64  `json:"grace_ms,omitempty"`
	MaxBufferRecords  int64  `json:"max_buffer_records,omitempty"`
}

// FilterFunc is a pure deterministic predicate.
type FilterFunc func(ev *core.Event) (bool, error)

// MapFunc is a pure deterministic transformation; it mutates the copy it receives.
type MapFunc func(ev *core.Event) error

var (
	filterRegistry = map[string]FilterFunc{}
	mapRegistry    = map[string]MapFunc{}
	aggregateFns   = map[string]bool{"sum_count": true}
)

// RegisterFilter adds a named filter function to the registry.
func RegisterFilter(name string, fn FilterFunc) { filterRegistry[name] = fn }

// RegisterMap adds a named map function to the registry.
func RegisterMap(name string, fn MapFunc) { mapRegistry[name] = fn }

// FnExists reports whether a named function is registered for an operator type.
// It is used by graph validation so jobs cannot reference unknown functions.
func FnExists(opType, fn string) bool {
	switch opType {
	case "filter":
		_, ok := filterRegistry[fn]
		return ok
	case "map":
		_, ok := mapRegistry[fn]
		return ok
	case "tumbling":
		return aggregateFns[fn]
	case "keyBy", "join":
		return fn == ""
	default:
		return false
	}
}

// New constructs an operator instance for a physical task.
func New(cfg Config, jobID, taskID string, parallelism int, backend state.StateBackend, emit core.Emitter, counters core.Counters) (core.Operator, error) {
	ctx := &core.OperatorContext{
		JobID:       jobID,
		OperatorID:  cfg.OperatorID,
		TaskID:      taskID,
		Parallelism: parallelism,
		State:       backend,
		Emit:        emit,
		Counters:    counters,
	}
	switch cfg.OperatorType {
	case "filter":
		fn, ok := filterRegistry[cfg.Fn]
		if !ok {
			return nil, fmt.Errorf("unknown filter function %q", cfg.Fn)
		}
		return &transformOperator{cfg: cfg, ctx: ctx, filter: fn}, nil
	case "map":
		fn, ok := mapRegistry[cfg.Fn]
		if !ok {
			return nil, fmt.Errorf("unknown map function %q", cfg.Fn)
		}
		return &transformOperator{cfg: cfg, ctx: ctx, mapper: fn}, nil
	case "tumbling":
		if !aggregateFns[cfg.Fn] {
			return nil, fmt.Errorf("unknown aggregate function %q", cfg.Fn)
		}
		if cfg.SizeMs <= 0 {
			return nil, fmt.Errorf("tumbling window requires size_ms > 0")
		}
		return newWindowOperator(cfg, ctx), nil
	case "join":
		if cfg.IntervalMs < 0 {
			return nil, fmt.Errorf("join interval_ms must be >= 0")
		}
		if cfg.GraceMs < 0 {
			cfg.GraceMs = 0
		}
		return newJoinOperator(cfg, ctx), nil
	default:
		return nil, fmt.Errorf("unsupported operator type %q", cfg.OperatorType)
	}
}

func init() {
	RegisterFilter("amount_ge_100000", filterAmountGe100000)
	RegisterFilter("accept_all", func(ev *core.Event) (bool, error) { return true, nil })
	RegisterMap("identity", func(ev *core.Event) error { return nil })
	RegisterMap("normalize_product", mapNormalizeProduct)
	RegisterMap("add_fee_paise", mapAddFeePaise)
}
