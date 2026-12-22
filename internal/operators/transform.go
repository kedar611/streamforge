package operators

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/streamforge/streamforge/internal/core"
)

// filterAmountGe100000 keeps orders whose amount_paise is at least 1000 INR (100000 paise).
func filterAmountGe100000(ev *core.Event) (bool, error) {
	m, err := core.DecodePayload(ev.Payload)
	if err != nil {
		return false, err
	}
	amount, err := core.IntField(m, "amount_paise")
	if err != nil {
		return false, err
	}
	return amount >= 100000, nil
}

// mapNormalizeProduct trims surrounding whitespace from the product field.
func mapNormalizeProduct(ev *core.Event) error {
	m, err := core.DecodePayload(ev.Payload)
	if err != nil {
		return err
	}
	product, err := core.StringField(m, "product")
	if err != nil {
		return err
	}
	norm := strings.TrimSpace(product)
	if norm == "" {
		return errors.New("product is empty after normalization")
	}
	m["product"] = norm
	b, err := core.EncodePayload(m)
	if err != nil {
		return err
	}
	ev.Payload = b
	return nil
}

// mapAddFeePaise adds fee_paise = floor(amount_paise / 100) to the payload.
func mapAddFeePaise(ev *core.Event) error {
	m, err := core.DecodePayload(ev.Payload)
	if err != nil {
		return err
	}
	amount, err := core.IntField(m, "amount_paise")
	if err != nil {
		return err
	}
	m["fee_paise"] = amount / 100
	b, err := core.EncodePayload(m)
	if err != nil {
		return err
	}
	ev.Payload = b
	return nil
}

// EmitReject sends a rejected record to the reject side output and increments metrics.
func EmitReject(ctx *core.OperatorContext, ev *core.Event, reason, detail string) error {
	payload := map[string]any{
		"event_id":      ev.ID,
		"reason":        reason,
		"job_id":        ctx.JobID,
		"operator_id":   ctx.OperatorID,
		"event_time_ms": ev.EventTimeMs,
		"key":           ev.Key,
		"source":        ev.Source,
		"partition":     ev.Partition,
		"offset":        ev.Offset,
	}
	if detail != "" {
		payload["detail"] = detail
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	rej := &core.Event{
		ID:          fmt.Sprintf("reject/%s/%s", ctx.OperatorID, ev.ID),
		Key:         ev.Key,
		EventTimeMs: ev.EventTimeMs,
		Payload:     b,
		Source:      "reject",
	}
	ctx.Counters.Add("rejected", 1)
	return ctx.Emit.EmitSide("reject", rej)
}

// EmitLate sends a too-late record to the committed late-data side output.
func EmitLate(ctx *core.OperatorContext, ev *core.Event, reason string, watermark int64) error {
	payload := map[string]any{
		"event_id":      ev.ID,
		"reason":        reason,
		"job_id":        ctx.JobID,
		"operator_id":   ctx.OperatorID,
		"event_time_ms": ev.EventTimeMs,
		"watermark_ms":  watermark,
		"key":           ev.Key,
		"source":        ev.Source,
		"partition":     ev.Partition,
		"offset":        ev.Offset,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	late := &core.Event{
		ID:          fmt.Sprintf("late/%s/%s", ctx.OperatorID, ev.ID),
		Key:         ev.Key,
		EventTimeMs: ev.EventTimeMs,
		Payload:     b,
		Source:      "late",
	}
	ctx.Counters.Add("late_emitted", 1)
	return ctx.Emit.EmitSide("late", late)
}

type transformOperator struct {
	cfg    Config
	ctx    *core.OperatorContext
	filter FilterFunc
	mapper MapFunc
}

func (o *transformOperator) Open(ctx *core.OperatorContext) error {
	o.ctx = ctx
	return nil
}

func (o *transformOperator) OnEvent(port int, ev *core.Event) error {
	if o.filter != nil {
		ok, err := o.filter(ev)
		if err != nil {
			return EmitReject(o.ctx, ev, "invalid_payload", err.Error())
		}
		if !ok {
			return nil
		}
		return o.ctx.Emit.EmitEvent(ev)
	}
	// Map: preserve ID, key and event time; transform a copy of the payload.
	cp := *ev
	cp.Payload = append([]byte(nil), ev.Payload...)
	if err := o.mapper(&cp); err != nil {
		return EmitReject(o.ctx, ev, "map_failed", err.Error())
	}
	return o.ctx.Emit.EmitEvent(&cp)
}

func (o *transformOperator) OnWatermark(wm int64) error { return nil }

func (o *transformOperator) TranslateWatermark(wm int64) int64 { return wm }

func (o *transformOperator) Snapshot() ([]byte, error) { return nil, nil }

func (o *transformOperator) Restore(meta []byte) error { return nil }

func (o *transformOperator) Close() error { return nil }

// SafeAddInt64 adds two int64 values, returning false on overflow.
func SafeAddInt64(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}
