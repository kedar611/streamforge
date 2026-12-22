package runtime

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/eventtime"
	"github.com/streamforge/streamforge/internal/state"
	"github.com/streamforge/streamforge/internal/transport"
)

func (t *taskInstance) runSink() error {
	t.setStatus(StatusRunning)
	t.startInputPumps()
	defer t.stopInputPumps()
	defer func() {
		if t.writer != nil {
			_ = t.writer.Close()
		}
	}()
	for {
		if err := t.ctx.Err(); err != nil {
			return err
		}
		if t.allInputsFinished() {
			if err := t.writer.Close(); err != nil {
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
		if err := t.handleSinkEnvelope(in, msg.env); err != nil {
			return err
		}
	}
}

func (t *taskInstance) handleSinkEnvelope(in *inputState, env core.Envelope) error {
	if err := t.validateEnvelope(in, env); err != nil {
		return err
	}
	switch env.Kind {
	case core.KindData:
		if env.Data == nil {
			return errors.New("DATA envelope without event")
		}
		t.metrics.Add("events_in", 1)
		if t.slowDelay > 0 {
			select {
			case <-t.ctx.Done():
				return t.ctx.Err()
			case <-time.After(t.slowDelay):
			}
		}
		if err := t.writer.WriteRecord(core.RecordFromEvent(env.Data)); err != nil {
			return err
		}
		t.metrics.Add("records_written", 1)
		t.metrics.Add("events_processed", 1)
		return nil
	case core.KindWatermark:
		if env.Watermark < in.lastWM {
			return fmt.Errorf("non-monotonic watermark on %s: %d < %d", in.channelID, env.Watermark, in.lastWM)
		}
		in.lastWM = env.Watermark
		vals := make([]int64, 0, len(t.inputs))
		for _, x := range t.inputs {
			if !x.finished.Load() {
				vals = append(vals, x.lastWM)
			}
		}
		wm := core.TerminalWatermark
		if len(vals) > 0 {
			wm = eventtime.CombineWatermarks(vals)
		}
		if wm > t.taskWM.Load() {
			t.taskWM.Store(wm)
			t.metrics.Set("watermark", wm)
		}
		return nil
	case core.KindBarrier:
		return t.handleSinkBarrier(in, env.Checkpoint)
	case core.KindEnd:
		in.finished.Store(true)
		return nil
	default:
		return fmt.Errorf("unknown envelope kind %d", env.Kind)
	}
}

func (t *taskInstance) handleSinkBarrier(in *inputState, cp uint64) error {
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
	alignMs := time.Since(t.alignStart).Milliseconds()
	snapStart := time.Now()
	chunk, err := t.writer.Finalize(cp)
	if err != nil {
		return err
	}
	var chunks []*pb.SinkChunk
	if chunk != nil {
		chunks = append(chunks, &pb.SinkChunk{
			TaskId: t.taskID, Kind: t.sideKind, Path: chunk.Path,
			Records: chunk.Records, Bytes: chunk.Bytes, Sha256: chunk.SHA256,
		})
	}
	extra, err := t.buildTaskMeta(nil, t.sideKind)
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
	t.ackCheckpoint(cp, art, chunks, nil, alignMs, snapMs)
	for _, x := range t.inputs {
		x.blocked.Store(false)
		x.barrierSeen.Store(false)
	}
	t.curCheckpoint = 0
	return nil
}
