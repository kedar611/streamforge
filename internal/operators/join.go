package operators

import (
	"container/heap"
	"encoding/json"
	"fmt"
	"math"

	"github.com/streamforge/streamforge/internal/core"
)

const (
	joinLeftNamespace  = "join-left"
	joinRightNamespace = "join-right"
)

// joinRecord is one buffered input record.
type joinRecord struct {
	EventID     string          `json:"event_id"`
	Key         string          `json:"key"`
	EventTimeMs int64           `json:"event_time_ms"`
	Payload     json.RawMessage `json:"payload"`
}

// joinExpiry tracks when a buffered record can be evicted.
type joinExpiry struct {
	ExpireAt int64  `json:"expire_at"` // event_time + interval + grace
	Key      string `json:"key"`
	Side     int    `json:"side"` // 0 left, 1 right
	EventID  string `json:"event_id"`
}

type expiryHeap []joinExpiry

func (h expiryHeap) Len() int { return len(h) }
func (h expiryHeap) Less(i, j int) bool {
	if h[i].ExpireAt != h[j].ExpireAt {
		return h[i].ExpireAt < h[j].ExpireAt
	}
	if h[i].Key != h[j].Key {
		return h[i].Key < h[j].Key
	}
	if h[i].Side != h[j].Side {
		return h[i].Side < h[j].Side
	}
	return h[i].EventID < h[j].EventID
}
func (h expiryHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *expiryHeap) Push(x any)   { *h = append(*h, x.(joinExpiry)) }
func (h *expiryHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// JoinOperator implements a bounded two-stream interval inner join (Blueprint Page 12).
// Both inputs are co-partitioned by join key. A pair matches when |left.ts - right.ts| <= interval.
type JoinOperator struct {
	cfg      Config
	ctx      *core.OperatorContext
	taskWM   int64
	expiries expiryHeap
	buffered int64
}

func newJoinOperator(cfg Config, ctx *core.OperatorContext) *JoinOperator {
	if cfg.MaxBufferRecords <= 0 {
		cfg.MaxBufferRecords = 1_000_000
	}
	return &JoinOperator{cfg: cfg, ctx: ctx, taskWM: core.NoWatermark}
}

func (o *JoinOperator) Open(ctx *core.OperatorContext) error {
	o.ctx = ctx
	return nil
}

func (o *JoinOperator) namespaceFor(side int) string {
	if side == 0 {
		return joinLeftNamespace
	}
	return joinRightNamespace
}

func (o *JoinOperator) loadRecords(ns, key string) ([]joinRecord, error) {
	raw, ok, err := o.ctx.State.Get(ns, key)
	if err != nil || !ok {
		return nil, err
	}
	var list []joinRecord
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("decode join buffer: %w", err)
	}
	return list, nil
}

func (o *JoinOperator) saveRecords(ns, key string, list []joinRecord) error {
	if len(list) == 0 {
		return o.ctx.State.Delete(ns, key)
	}
	b, err := json.Marshal(list)
	if err != nil {
		return err
	}
	return o.ctx.State.Put(ns, key, b)
}

func (o *JoinOperator) OnEvent(port int, ev *core.Event) error {
	if port != 0 && port != 1 {
		return fmt.Errorf("join operator received invalid input port %d", port)
	}
	if ev.Key == "" {
		return EmitReject(o.ctx, ev, "missing_key", "join requires a keyed event")
	}
	if o.taskWM == core.TerminalWatermark {
		o.ctx.Counters.Add("late_rejected", 1)
		return EmitLate(o.ctx, ev, "join_closed", o.taskWM)
	}
	if o.taskWM != core.NoWatermark {
		if cutoff, ok := SafeSubInt64(o.taskWM, o.cfg.GraceMs); ok && ev.EventTimeMs < cutoff {
			o.ctx.Counters.Add("late_rejected", 1)
			return EmitLate(o.ctx, ev, "before_join_grace", o.taskWM)
		}
	}
	if o.buffered >= o.cfg.MaxBufferRecords {
		o.ctx.Counters.Add("rejected", 1)
		return EmitReject(o.ctx, ev, "join_buffer_full", "configured per-task join buffer limit reached")
	}

	oppSide := 1 - port
	oppList, err := o.loadRecords(o.namespaceFor(oppSide), ev.Key)
	if err != nil {
		return err
	}
	newRec := joinRecord{
		EventID:     ev.ID,
		Key:         ev.Key,
		EventTimeMs: ev.EventTimeMs,
		Payload:     append(json.RawMessage(nil), ev.Payload...),
	}
	for _, rec := range oppList {
		if diff := absDiff(ev.EventTimeMs, rec.EventTimeMs); diff <= o.cfg.IntervalMs {
			if port == 0 {
				if err := emitJoined(o.ctx, o.cfg, ev.Key, newRec, rec, diff); err != nil {
					return err
				}
			} else {
				if err := emitJoined(o.ctx, o.cfg, ev.Key, rec, newRec, diff); err != nil {
					return err
				}
			}
		}
	}

	ownNs := o.namespaceFor(port)
	ownList, err := o.loadRecords(ownNs, ev.Key)
	if err != nil {
		return err
	}
	ownList = append(ownList, newRec)
	if err := o.saveRecords(ownNs, ev.Key, ownList); err != nil {
		return err
	}
	o.buffered++

	expireAt, ok := SafeAddInt64(ev.EventTimeMs, o.cfg.IntervalMs)
	if !ok {
		expireAt = math.MaxInt64
	} else if expireAt, ok = SafeAddInt64(expireAt, o.cfg.GraceMs); !ok {
		expireAt = math.MaxInt64
	}
	heap.Push(&o.expiries, joinExpiry{ExpireAt: expireAt, Key: ev.Key, Side: port, EventID: ev.ID})
	return nil
}

func (o *JoinOperator) OnWatermark(wm int64) error {
	if wm == core.NoWatermark {
		return nil
	}
	o.taskWM = wm
	for len(o.expiries) > 0 {
		top := o.expiries[0]
		expired := wm == core.TerminalWatermark || top.ExpireAt < wm
		if !expired {
			break
		}
		heap.Pop(&o.expiries)
		ns := o.namespaceFor(top.Side)
		list, err := o.loadRecords(ns, top.Key)
		if err != nil {
			return err
		}
		filtered := list[:0]
		removed := false
		for _, r := range list {
			if r.EventID == top.EventID {
				removed = true
				continue
			}
			filtered = append(filtered, r)
		}
		if removed && o.buffered > 0 {
			o.buffered--
		}
		if err := o.saveRecords(ns, top.Key, filtered); err != nil {
			return err
		}
	}
	return nil
}

func absDiff(a, b int64) int64 {
	if a >= b {
		d := a - b
		if d < 0 {
			return math.MaxInt64
		}
		return d
	}
	d := b - a
	if d < 0 {
		return math.MaxInt64
	}
	return d
}

// SafeSubInt64 subtracts b from a, returning false on overflow.
func SafeSubInt64(a, b int64) (int64, bool) {
	if b > 0 && a < math.MinInt64+b {
		return 0, false
	}
	if b < 0 && a > math.MaxInt64+b {
		return 0, false
	}
	return a - b, true
}
