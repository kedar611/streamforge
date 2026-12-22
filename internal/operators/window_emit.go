package operators

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/eventtime"
)

func (o *WindowOperator) emitResult(acc *windowAccumulator) error {
	start := acc.WindowStartMs
	end := start + o.cfg.SizeMs
	outID := fmt.Sprintf("%s/%s/%s/%d", o.ctx.JobID, o.ctx.OperatorID, acc.Key, start)
	var avg int64
	if acc.Count > 0 {
		avg = acc.Sum / acc.Count
	}
	payload := map[string]any{
		"id":              outID,
		"job_id":          o.ctx.JobID,
		"operator_id":     o.ctx.OperatorID,
		"key":             acc.Key,
		"sum_paise":       acc.Sum,
		"count":           acc.Count,
		"avg_paise":       avg,
		"min_paise":       acc.Min,
		"max_paise":       acc.Max,
		"window_start_ms": start,
		"window_end_ms":   end,
		"window_start":    time.UnixMilli(start).UTC().Format(time.RFC3339),
		"window_end":      time.UnixMilli(end).UTC().Format(time.RFC3339),
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	ev := &core.Event{
		ID:          outID,
		Key:         acc.Key,
		EventTimeMs: end - 1,
		Payload:     b,
		Source:      "window",
		Partition:   0,
		Offset:      start,
	}
	o.ctx.Counters.Add("windows_emitted", 1)
	return o.ctx.Emit.EmitEvent(ev)
}

// TranslateWatermark conservatively holds back outgoing progress by grace + 1 ms so
// that emitted window results (timestamped window_end - 1 ms) never appear late downstream.
func (o *WindowOperator) TranslateWatermark(wm int64) int64 {
	if wm == core.TerminalWatermark || wm == core.NoWatermark {
		return wm
	}
	hold := o.cfg.AllowedLatenessMs + 1
	if wm < core.NoWatermark+hold {
		return core.NoWatermark
	}
	out := wm - hold
	if out <= core.NoWatermark {
		return core.NoWatermark
	}
	return out
}

func (o *WindowOperator) Snapshot() ([]byte, error) {
	meta := windowMeta{TaskWatermark: o.taskWM, Timers: append([]eventtime.Timer(nil), o.timers...)}
	if len(meta.Timers) == 0 {
		meta.Timers = []eventtime.Timer{}
	}
	return json.Marshal(meta)
}

func (o *WindowOperator) Restore(meta []byte) error {
	o.timers = nil
	o.timerSet = map[string]bool{}
	if len(meta) == 0 {
		o.taskWM = core.NoWatermark
		return nil
	}
	var m windowMeta
	if err := json.Unmarshal(meta, &m); err != nil {
		return fmt.Errorf("decode window metadata: %w", err)
	}
	o.taskWM = m.TaskWatermark
	for _, t := range m.Timers {
		o.timers.PushTimer(t)
		o.timerSet[t.ID] = true
	}
	return nil
}

func (o *WindowOperator) Close() error { return nil }
