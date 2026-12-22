package operators

import (
	"encoding/json"
	"fmt"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/eventtime"
)

const windowNamespace = "window"

type windowAccumulator struct {
	Key           string `json:"key"`
	WindowStartMs int64  `json:"window_start_ms"`
	Sum           int64  `json:"sum"`
	Count         int64  `json:"count"`
	Min           int64  `json:"min"`
	Max           int64  `json:"max"`
}

type windowMeta struct {
	TaskWatermark int64             `json:"task_watermark"`
	Timers        []eventtime.Timer `json:"timers"`
}

// WindowOperator implements final-only event-time tumbling window aggregation
// (Blueprint Pages 10 and 11). Emits once when watermark >= window_end + allowed_lateness.
type WindowOperator struct {
	cfg      Config
	ctx      *core.OperatorContext
	taskWM   int64
	timers   eventtime.TimerHeap
	timerSet map[string]bool
}

func newWindowOperator(cfg Config, ctx *core.OperatorContext) *WindowOperator {
	return &WindowOperator{cfg: cfg, ctx: ctx, taskWM: core.NoWatermark, timerSet: map[string]bool{}}
}

func (o *WindowOperator) accKey(key string, windowStart int64) string {
	return fmt.Sprintf("%s\x00%d", key, windowStart)
}

func (o *WindowOperator) Open(ctx *core.OperatorContext) error {
	o.ctx = ctx
	if o.timerSet == nil {
		o.timerSet = map[string]bool{}
	}
	return nil
}

func (o *WindowOperator) OnEvent(port int, ev *core.Event) error {
	if ev.Key == "" {
		return EmitReject(o.ctx, ev, "missing_key", "tumbling window requires a keyed event")
	}
	start := eventtime.WindowStart(ev.EventTimeMs, o.cfg.SizeMs)
	end := eventtime.WindowEnd(start, o.cfg.SizeMs)
	expiry := eventtime.Expiry(end, o.cfg.AllowedLatenessMs)

	// Too-late record: the window is already finalized (watermark >= end + grace).
	if o.taskWM != core.NoWatermark && o.taskWM >= expiry {
		o.ctx.Counters.Add("late_rejected", 1)
		return EmitLate(o.ctx, ev, "window_expired", o.taskWM)
	}
	// Accepted late data: behind the watermark but still inside allowed lateness.
	if o.taskWM != core.NoWatermark && ev.EventTimeMs < o.taskWM {
		o.ctx.Counters.Add("late_accepted", 1)
	}

	payload, err := core.DecodePayload(ev.Payload)
	if err != nil {
		return EmitReject(o.ctx, ev, "invalid_payload", err.Error())
	}
	value, err := core.IntField(payload, o.cfg.ValueField)
	if err != nil {
		return EmitReject(o.ctx, ev, "invalid_value_field", err.Error())
	}

	key := o.accKey(ev.Key, start)
	var acc windowAccumulator
	raw, ok, err := o.ctx.State.Get(windowNamespace, key)
	if err != nil {
		return err
	}
	if ok {
		if err := json.Unmarshal(raw, &acc); err != nil {
			return fmt.Errorf("decode window accumulator: %w", err)
		}
		newSum, ok := SafeAddInt64(acc.Sum, value)
		if !ok {
			return EmitReject(o.ctx, ev, "sum_overflow", "int64 sum would overflow")
		}
		acc.Sum = newSum
		acc.Count++
		if value < acc.Min {
			acc.Min = value
		}
		if value > acc.Max {
			acc.Max = value
		}
	} else {
		acc = windowAccumulator{Key: ev.Key, WindowStartMs: start, Sum: value, Count: 1, Min: value, Max: value}
	}
	out, err := json.Marshal(&acc)
	if err != nil {
		return err
	}
	if err := o.ctx.State.Put(windowNamespace, key, out); err != nil {
		return err
	}

	timerID := fmt.Sprintf("%s:%s:%d", o.cfg.OperatorID, ev.Key, start)
	if !o.timerSet[timerID] {
		o.timerSet[timerID] = true
		o.timers.PushTimer(eventtime.Timer{ExpiryMs: expiry, Key: ev.Key, WindowStart: start, ID: timerID})
	}
	return nil
}

func (o *WindowOperator) OnWatermark(wm int64) error {
	if wm == core.NoWatermark {
		return nil
	}
	o.taskWM = wm
	due := o.timers.PopDue(wm)
	for _, t := range due {
		delete(o.timerSet, t.ID)
		key := o.accKey(t.Key, t.WindowStart)
		raw, ok, err := o.ctx.State.Get(windowNamespace, key)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if err := o.ctx.State.Delete(windowNamespace, key); err != nil {
			return err
		}
		var acc windowAccumulator
		if err := json.Unmarshal(raw, &acc); err != nil {
			return fmt.Errorf("decode window accumulator: %w", err)
		}
		if err := o.emitResult(&acc); err != nil {
			return err
		}
	}
	return nil
}
