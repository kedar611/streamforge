package runtime

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/core"
)

type taskEmitter struct {
	t *taskInstance
}

func newTaskEmitter(t *taskInstance) *taskEmitter { return &taskEmitter{t: t} }

func outputStream(spec *pb.OutputSpec) string {
	if spec == nil || spec.Stream == "" {
		return "main"
	}
	return spec.Stream
}

func (e *taskEmitter) edgesFor(stream string) []*outputEdge {
	var out []*outputEdge
	for _, ed := range e.t.outputs {
		if ed.stream == stream {
			out = append(out, ed)
		}
	}
	return out
}

func (e *taskEmitter) sendData(ed *outputEdge, ev *core.Event) error {
	seq := ed.sequence
	ed.sequence++
	env := core.DataEnvelope(e.t.attempt, ed.spec.ChannelId, seq, ev)
	if err := ed.channel.Send(e.t.ctx, env); err != nil {
		return fmt.Errorf("send DATA on %s: %w", ed.spec.ChannelId, err)
	}
	return nil
}

// EmitEvent routes an event on the main stream: forward edges receive a copy,
// hash edges extract the configured key once (stable FNV-1a) and pick the target task,
// single edges (side sinks) always receive the event.
func (e *taskEmitter) EmitEvent(ev *core.Event) error {
	edges := e.edgesFor("main")
	if len(edges) == 0 {
		e.t.metrics.Add("events_dropped", 1)
		return nil
	}
	var forward, single []*outputEdge
	hashGroups := map[string][]*outputEdge{}
	var hashOrder []string
	for _, ed := range edges {
		switch ed.spec.Mode {
		case "hash":
			k := ed.spec.KeyField + "|" + strconv.Itoa(int(ed.spec.ToParallelism))
			if _, ok := hashGroups[k]; !ok {
				hashOrder = append(hashOrder, k)
			}
			hashGroups[k] = append(hashGroups[k], ed)
		case "forward":
			forward = append(forward, ed)
		default:
			single = append(single, ed)
		}
	}
	e.t.metrics.Add("events_out", 1)
	for _, ed := range forward {
		if err := e.sendData(ed, ev); err != nil {
			return err
		}
	}
	for _, ed := range single {
		if err := e.sendData(ed, ev); err != nil {
			return err
		}
	}
	for _, k := range hashOrder {
		group := hashGroups[k]
		parts := strings.SplitN(k, "|", 2)
		keyField := parts[0]
		parallelism, _ := strconv.Atoi(parts[1])
		key, err := core.ExtractKeyField(ev.Payload, keyField)
		if err != nil {
			return e.t.emitKeyReject(ev, keyField, err)
		}
		ev.Key = key
		target := core.PartitionForKey(key, parallelism)
		for _, ed := range group {
			if int(ed.spec.ToIndex) == target {
				if err := e.sendData(ed, ev); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// EmitSide emits an event on a side stream ("late" or "reject").
func (e *taskEmitter) EmitSide(stream string, ev *core.Event) error {
	edges := e.edgesFor(stream)
	if len(edges) == 0 {
		e.t.metrics.Add("side_dropped", 1)
		return nil
	}
	e.t.metrics.Add("side_out", 1)
	for _, ed := range edges {
		if err := e.sendData(ed, ev); err != nil {
			return err
		}
	}
	return nil
}

func (e *taskEmitter) broadcast(kind core.Kind, watermark int64, cp uint64) error {
	for _, ed := range e.t.outputs {
		seq := ed.sequence
		ed.sequence++
		var env core.Envelope
		switch kind {
		case core.KindWatermark:
			env = core.WatermarkEnvelope(e.t.attempt, ed.spec.ChannelId, seq, watermark)
		case core.KindBarrier:
			env = core.BarrierEnvelope(e.t.attempt, ed.spec.ChannelId, seq, cp)
		case core.KindEnd:
			env = core.EndEnvelope(e.t.attempt, ed.spec.ChannelId, seq)
		}
		if err := ed.channel.Send(e.t.ctx, env); err != nil {
			return fmt.Errorf("send %s on %s: %w", kind, ed.spec.ChannelId, err)
		}
	}
	return nil
}

func (e *taskEmitter) EmitWatermark(wm int64) error {
	return e.broadcast(core.KindWatermark, wm, 0)
}

func (e *taskEmitter) EmitBarrier(checkpoint uint64) error {
	return e.broadcast(core.KindBarrier, 0, checkpoint)
}

func (e *taskEmitter) EmitEnd() error {
	return e.broadcast(core.KindEnd, 0, 0)
}

// emitKeyReject routes a record that cannot be keyed to the reject side output.
func (t *taskInstance) emitKeyReject(ev *core.Event, keyField string, keyErr error) error {
	payload := map[string]any{
		"event_id":      ev.ID,
		"reason":        "missing_key_field",
		"detail":        keyErr.Error(),
		"key_field":     keyField,
		"job_id":        t.jobID,
		"event_time_ms": ev.EventTimeMs,
		"source":        ev.Source,
		"partition":     ev.Partition,
		"offset":        ev.Offset,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	rej := &core.Event{
		ID:          "reject/key/" + ev.ID,
		Key:         ev.Key,
		EventTimeMs: ev.EventTimeMs,
		Payload:     b,
		Source:      "reject",
		Partition:   ev.Partition,
		Offset:      ev.Offset,
	}
	t.metrics.Add("rejected", 1)
	return t.emitter.EmitSide("reject", rej)
}

// emitReject sends an already-built reject event to the reject side output.
func (t *taskInstance) emitReject(rej *core.Event) error {
	t.metrics.Add("rejected", 1)
	return t.emitter.EmitSide("reject", rej)
}
