package operators

import (
	"container/heap"
	"encoding/json"
	"fmt"

	"github.com/streamforge/streamforge/internal/core"
)

type joinMeta struct {
	TaskWatermark int64         `json:"task_watermark"`
	Expiries      []joinExpiry  `json:"expiries"`
	Buffered      int64         `json:"buffered"`
}

func emitJoined(ctx *core.OperatorContext, cfg Config, key string, left, right joinRecord, diff int64) error {
	seed := fmt.Sprintf("%s|%s|%s|%s", ctx.JobID, ctx.OperatorID, left.EventID, right.EventID)
	pairID := fmt.Sprintf("%016x", core.StableHash64([]byte(seed)))
	outID := fmt.Sprintf("%s/%s/%s", ctx.JobID, ctx.OperatorID, pairID)
	maxTs := left.EventTimeMs
	if right.EventTimeMs > maxTs {
		maxTs = right.EventTimeMs
	}
	payload := map[string]any{
		"id":                  outID,
		"job_id":              ctx.JobID,
		"operator_id":         ctx.OperatorID,
		"join_key":            key,
		"left_id":             left.EventID,
		"right_id":            right.EventID,
		"left_event_time_ms":  left.EventTimeMs,
		"right_event_time_ms": right.EventTimeMs,
		"event_time_ms":       maxTs,
		"time_diff_ms":        diff,
		"left_payload":        left.Payload,
		"right_payload":       right.Payload,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	ev := &core.Event{
		ID:          outID,
		Key:         key,
		EventTimeMs: maxTs,
		Payload:     b,
		Source:      "join",
	}
	ctx.Counters.Add("joins_emitted", 1)
	return ctx.Emit.EmitEvent(ev)
}

// TranslateWatermark holds back outgoing progress by join grace + 1 ms so that
// joined results are emitted before downstream watermarks advance past them.
func (o *JoinOperator) TranslateWatermark(wm int64) int64 {
	if wm == core.TerminalWatermark || wm == core.NoWatermark {
		return wm
	}
	hold := o.cfg.GraceMs + 1
	if wm < core.NoWatermark+hold {
		return core.NoWatermark
	}
	out := wm - hold
	if out <= core.NoWatermark {
		return core.NoWatermark
	}
	return out
}

func (o *JoinOperator) Snapshot() ([]byte, error) {
	meta := joinMeta{
		TaskWatermark: o.taskWM,
		Expiries:      append([]joinExpiry(nil), o.expiries...),
		Buffered:      o.buffered,
	}
	if len(meta.Expiries) == 0 {
		meta.Expiries = []joinExpiry{}
	}
	return json.Marshal(meta)
}

func (o *JoinOperator) Restore(meta []byte) error {
	o.expiries = nil
	o.buffered = 0
	if len(meta) == 0 {
		o.taskWM = core.NoWatermark
		return nil
	}
	var m joinMeta
	if err := json.Unmarshal(meta, &m); err != nil {
		return fmt.Errorf("decode join metadata: %w", err)
	}
	o.taskWM = m.TaskWatermark
	o.buffered = m.Buffered
	for _, e := range m.Expiries {
		heap.Push(&o.expiries, e)
	}
	return nil
}

func (o *JoinOperator) Close() error { return nil }
