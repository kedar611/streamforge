package runtime

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/eventtime"
	"github.com/streamforge/streamforge/internal/state"
	"github.com/streamforge/streamforge/internal/transport"
)

func (t *taskInstance) runOperator() error {
	t.setStatus(StatusRunning)
	t.startInputPumps()
	defer t.stopInputPumps()
	defer func() {
		if t.operator != nil {
			_ = t.operator.Close()
		}
	}()
	for {
		if err := t.ctx.Err(); err != nil {
			return err
		}
		if t.allInputsFinished() {
			if err := t.operator.Close(); err != nil {
				return err
			}
			if err := t.emitter.EmitEnd(); err != nil {
				return err
			}
			return nil
		}
		cases := []reflect.SelectCase{{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(t.ctx.Done())}}
		active := make([]*inputState, 0, len(t.inputs))
		for _, in := range t.inputs {
			if in.blocked.Load() || in.finished.Load() {
				continue
			}
			cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(in.msgCh)})
			active = append(active, in)
		}
		if len(active) == 0 {
			return errAllInputsBlocked
		}
		chosen, val, recvOK := reflect.Select(cases)
		if chosen == 0 {
			return t.ctx.Err()
		}
		in := active[chosen-1]
		if !recvOK {
			return fmt.Errorf("input channel %s closed unexpectedly", in.channelID)
		}
		msg := val.Interface().(inMsg)
		if msg.err != nil {
			if errors.Is(msg.err, transport.ErrClosed) || errors.Is(msg.err, context.Canceled) {
				return msg.err
			}
			return fmt.Errorf("receive on %s: %w", in.channelID, msg.err)
		}
		if err := t.handleOperatorEnvelope(in, msg.env); err != nil {
			return err
		}
	}
}

func (t *taskInstance) handleOperatorEnvelope(in *inputState, env core.Envelope) error {
	if err := t.validateEnvelope(in, env); err != nil {
		return err
	}
	switch env.Kind {
	case core.KindData:
		if env.Data == nil {
			return errors.New("DATA envelope without event")
		}
		t.metrics.Add("events_in", 1)
		if err := t.operator.OnEvent(in.port, env.Data); err != nil {
			return err
		}
		t.metrics.Add("events_processed", 1)
		return nil
	case core.KindWatermark:
		if env.Watermark < in.lastWM {
			return fmt.Errorf("non-monotonic watermark on %s: %d < %d", in.channelID, env.Watermark, in.lastWM)
		}
		in.lastWM = env.Watermark
		return t.recomputeWatermark()
	case core.KindBarrier:
		return t.handleOperatorBarrier(in, env.Checkpoint)
	case core.KindEnd:
		in.finished.Store(true)
		return nil
	default:
		return fmt.Errorf("unknown envelope kind %d", env.Kind)
	}
}

func (t *taskInstance) recomputeWatermark() error {
	vals := make([]int64, 0, len(t.inputs))
	for _, in := range t.inputs {
		if in.finished.Load() {
			continue
		}
		vals = append(vals, in.lastWM)
	}
	var wm int64
	if len(vals) == 0 {
		wm = core.TerminalWatermark
	} else {
		wm = eventtime.CombineWatermarks(vals)
	}
	if wm == core.NoWatermark || wm <= t.taskWM.Load() {
		return nil
	}
	t.taskWM.Store(wm)
	t.metrics.Set("watermark", wm)
	if err := t.operator.OnWatermark(wm); err != nil {
		return err
	}
	out := t.operator.TranslateWatermark(wm)
	prev := t.lastOutWM.Load()
	if out > prev || (out == core.TerminalWatermark && prev != core.TerminalWatermark) {
		if err := t.emitter.EmitWatermark(out); err != nil {
			return err
		}
		t.lastOutWM.Store(out)
	}
	return nil
}

func (t *taskInstance) handleOperatorBarrier(in *inputState, cp uint64) error {
	if t.curCheckpoint == 0 {
		t.curCheckpoint = cp
		t.alignStart = time.Now()
		for _, x := range t.inputs {
			x.barrierSeen.Store(false)
		}
	}
	if cp != t.curCheckpoint {
		return fmt.Errorf("concurrent barrier %d while checkpoint %d in progress", cp, t.curCheckpoint)
	}
	if in.barrierSeen.Load() {
		return fmt.Errorf("duplicate barrier %d on %s", cp, in.channelID)
	}
	in.barrierSeen.Store(true)
	in.blocked.Store(true)
	for _, x := range t.inputs {
		if !x.barrierSeen.Load() {
			return nil
		}
	}
	// All inputs aligned: take a synchronous snapshot and forward the barrier.
	alignMs := time.Since(t.alignStart).Milliseconds()
	snapStart := time.Now()
	opMeta, err := t.operator.Snapshot()
	if err != nil {
		return err
	}
	extra, err := t.buildTaskMeta(opMeta, "")
	if err != nil {
		return err
	}
	path := t.store.TaskStatePath(t.jobID, t.attempt, cp, t.taskID)
	meta := state.SnapshotMeta{
		SchemaVersion: state.SchemaVersion, JobID: t.jobID, GraphHash: t.graphHash, TaskID: t.taskID,
		Attempt: t.attempt, CheckpointID: cp, Extra: extra, Path: path,
	}
	art, err := t.backend.Snapshot(t.ctx, meta)
	if err != nil {
		return err
	}
	snapMs := time.Since(snapStart).Milliseconds()
	if err := t.emitter.EmitBarrier(cp); err != nil {
		return err
	}
	t.ackCheckpoint(cp, art, nil, nil, alignMs, snapMs)
	for _, x := range t.inputs {
		x.blocked.Store(false)
		x.barrierSeen.Store(false)
	}
	t.curCheckpoint = 0
	return nil
}
