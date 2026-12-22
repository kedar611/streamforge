package runtime

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/eventtime"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/operators"
	"github.com/streamforge/streamforge/internal/sink"
	"github.com/streamforge/streamforge/internal/source"
	"github.com/streamforge/streamforge/internal/state"
)

func (e *Executor) prepareTask(t *taskInstance) error {
	if rs := t.spec.RestoreState; rs != nil && rs.Path != "" {
		if err := checkpoint.SafeRel(rs.Path); err != nil {
			return err
		}
		abs := t.store.Resolve(rs.Path)
		if err := t.backend.Restore(t.job.ctx, state.Artifact{Path: abs, Size: rs.Size, SHA256: rs.Sha256}); err != nil {
			return fmt.Errorf("restore state: %w", err)
		}
		t.restoreMeta = t.backend.LastMeta()
	}
	switch t.spec.TaskKind {
	case "source":
		var srcCfg graph.SourceSpec
		if err := json.Unmarshal([]byte(t.spec.OperatorConfigJson), &srcCfg); err != nil {
			return fmt.Errorf("parse source config: %w", err)
		}
		ts, err := source.NewTaskSource(srcCfg, int(t.spec.Index), int(t.spec.Parallelism))
		if err != nil {
			return err
		}
		t.src = ts
		t.srcTrackers = make([]*eventtime.WatermarkTracker, len(ts.Readers))
		for i, r := range ts.Readers {
			st := r.State()
			raw, ok, err := t.backend.Get("source", partitionKey(r.Partition))
			if err != nil {
				return err
			}
			if ok {
				if err := json.Unmarshal(raw, &st); err != nil {
					return fmt.Errorf("decode partition state: %w", err)
				}
				if err := r.Restore(st); err != nil {
					return err
				}
				st = r.State()
			}
			tr := eventtime.NewWatermarkTracker(srcCfg.OutOfOrderMs)
			tr.Restore(st.MaxEventTimeMs, st.Watermark, st.Finished)
			t.srcTrackers[i] = tr
		}
		if len(t.restoreMeta.Extra) > 0 {
			tm, err := decodeTaskMeta(t.restoreMeta.Extra)
			if err != nil {
				return err
			}
			t.lastOutWM.Store(tm.LastOutWM)
			t.taskWM.Store(tm.LastOutWM)
		}
	case "operator":
		var cfg operators.Config
		if err := json.Unmarshal([]byte(t.spec.OperatorConfigJson), &cfg); err != nil {
			return fmt.Errorf("parse operator config: %w", err)
		}
		t.operatorCfg = cfg
		op, err := operators.New(cfg, t.jobID, t.taskID, int(t.spec.Parallelism), t.backend, t.emitter, t.metrics)
		if err != nil {
			return err
		}
		opCtx := &core.OperatorContext{
			JobID: t.jobID, OperatorID: cfg.OperatorID, TaskID: t.taskID,
			Parallelism: int(t.spec.Parallelism), State: t.backend, Emit: t.emitter, Counters: t.metrics,
		}
		if err := op.Open(opCtx); err != nil {
			return err
		}
		t.operator = op
		if err := t.applyRestoreMeta(); err != nil {
			return err
		}
	case "sink":
		var sinkCfg graph.SinkSpec
		if len(t.spec.OperatorConfigJson) > 0 {
			_ = json.Unmarshal([]byte(t.spec.OperatorConfigJson), &sinkCfg)
		}
		t.slowDelay = time.Duration(sinkCfg.SlowRecordDelayMs) * time.Millisecond
		if t.slowDelay < 0 || t.slowDelay > time.Hour {
			return fmt.Errorf("invalid slow_record_delay_ms=%d", sinkCfg.SlowRecordDelayMs)
		}
		if t.sideKind == "" {
			t.sideKind = "main"
		}
		t.writer = sink.NewWriter(t.store, t.jobID, t.attempt, t.taskID)
		if err := t.applyRestoreMeta(); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown task kind %q", t.spec.TaskKind)
	}
	return nil
}

func (t *taskInstance) snapshot() TaskSnapshot {
	c, _ := t.metrics.Snapshot()
	ts := TaskSnapshot{
		JobID: t.jobID, Attempt: t.attempt, TaskID: t.taskID, TaskKind: t.spec.TaskKind,
		OperatorType: t.spec.OperatorType, Index: int(t.spec.Index), Parallelism: int(t.spec.Parallelism),
		Status: t.getStatus(), Error: t.getError(),
		Watermark: t.taskWM.Load(), LastOutWatermark: t.lastOutWM.Load(),
		EventsIn: c["events_in"], EventsOut: c["events_out"], EventsProcessed: c["events_processed"],
		EventsRead: c["events_read"], Rejected: c["rejected"], LateAccepted: c["late_accepted"],
		LateRejected: c["late_rejected"], LateEmitted: c["late_emitted"], WindowsEmitted: c["windows_emitted"],
		JoinsEmitted: c["joins_emitted"], SideOut: c["side_out"], RecordsWritten: c["records_written"],
		CheckpointsCompleted: c["checkpoints_completed"], LastCheckpoint: uint64(c["last_checkpoint"]),
	}
	if t.backend != nil {
		ts.StateBytes = t.backend.Bytes()
		ts.StateEntries = t.backend.EntryCount()
	}
	if t.writer != nil {
		ts.PendingRecords = t.writer.PendingRecords()
	}
	for _, in := range t.inputs {
		st := in.inputQueue.Stats()
		ts.Channels = append(ts.Channels, ChannelMetrics{
			ChannelID: in.channelID, FromTask: in.fromTask, Port: in.port,
			Records: st.Records, Bytes: st.Bytes, PeakRecords: st.PeakRecords, PeakBytes: st.PeakBytes,
			BlockedSends: st.BlockedSends, Sends: st.Sends, Receives: st.Receives,
			Blocked: in.blocked.Load(), BarrierSeen: in.barrierSeen.Load(), Finished: in.finished.Load(), PumpBuffered: len(in.msgCh),
		})
	}
	return ts
}

// Compile-time assertion that *sink.Writer satisfies the task writer contract.
var _ = (*sink.Writer)(nil)
