package runtime

import (
	"encoding/json"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/state"
)

// handleSourceTrigger snapshots source offsets/watermarks, emits BARRIER on every outgoing
// edge and (for the final checkpoint) END afterwards, then acknowledges the checkpoint.
func (t *taskInstance) handleSourceTrigger(msg sourceCtrlMsg) (stop bool, err error) {
	readers := t.src.Readers
	alignStart := time.Now()
	var offsets []*pb.SourceOffset
	for i, r := range readers {
		tr := t.srcTrackers[i]
		st := r.State()
		st.MaxEventTimeMs = tr.MaxSeenMs
		st.Watermark = tr.WatermarkMs
		if tr.Finished {
			st.Finished = true
		}
		if st.Finished {
			st.Watermark = core.TerminalWatermark
		}
		b, err := json.Marshal(st)
		if err != nil {
			return false, err
		}
		if err := t.backend.Put("source", partitionKey(st.Partition), b); err != nil {
			return false, err
		}
		offsets = append(offsets, &pb.SourceOffset{
			TaskId: t.taskID, Partition: st.Partition, NextOffset: st.NextOffset,
			MaxEventTimeMs: st.MaxEventTimeMs, Watermark: st.Watermark, Finished: st.Finished,
		})
	}
	snapStart := time.Now()
	extra, err := t.buildTaskMeta(nil, "")
	if err != nil {
		return false, err
	}
	path := t.store.TaskStatePath(t.jobID, t.attempt, msg.checkpointID, t.taskID)
	meta := state.SnapshotMeta{
		SchemaVersion: state.SchemaVersion, JobID: t.jobID, GraphHash: t.graphHash, TaskID: t.taskID,
		Attempt: t.attempt, CheckpointID: msg.checkpointID, Extra: extra, Path: path,
	}
	art, err := t.backend.Snapshot(t.ctx, meta)
	if err != nil {
		return false, err
	}
	snapMs := time.Since(snapStart).Milliseconds()
	alignMs := snapStart.Sub(alignStart).Milliseconds()
	if err := t.emitter.EmitBarrier(msg.checkpointID); err != nil {
		return false, err
	}
	if msg.final {
		if err := t.emitter.EmitEnd(); err != nil {
			return false, err
		}
	}
	t.ackCheckpoint(msg.checkpointID, art, nil, offsets, alignMs, snapMs)
	return msg.final, nil
}
