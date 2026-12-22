package coordinator

import (
	"fmt"
	"log"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/store"
)

// handleAck validates task checkpoint acknowledgments and atomically publishes the
// manifest once every expected participant acknowledged (Blueprint Pages 16 and 17).
func (s *Service) handleAck(req *pb.CheckpointAck) *pb.Ack {
	var actions []action
	now := time.Now()
	s.mu.Lock()
	job, ok := s.jobs[req.JobId]
	if !ok {
		s.mu.Unlock()
		return &pb.Ack{Ok: false, Message: "unknown job"}
	}
	if req.Attempt != job.attempt {
		current := job.attempt
		s.mu.Unlock()
		return &pb.Ack{Ok: false, Message: fmt.Sprintf("stale attempt %d (current %d)", req.Attempt, current)}
	}
	if job.terminal() {
		s.mu.Unlock()
		return &pb.Ack{Ok: false, Message: "job is terminal"}
	}
	if job.state != StateCheckpointing || job.active == nil || job.active.id != req.CheckpointId {
		s.mu.Unlock()
		return &pb.Ack{Ok: false, Message: fmt.Sprintf("no in-flight checkpoint %d", req.CheckpointId)}
	}
	if _, known := job.expected[req.TaskId]; !known {
		s.mu.Unlock()
		return &pb.Ack{Ok: false, Message: "unknown task"}
	}
	if _, dup := job.acks[req.TaskId]; dup {
		s.mu.Unlock()
		return &pb.Ack{Ok: false, Message: "duplicate checkpoint ack"}
	}
	if req.Error != "" {
		reason := fmt.Sprintf("checkpoint %d failed on task %s: %s", req.CheckpointId, req.TaskId, req.Error)
		if act, failed := s.failAttemptLocked(job, job.attempt, reason, now); failed {
			actions = append(actions, act)
		}
		s.mu.Unlock()
		for _, act := range actions {
			s.executeAction(act)
		}
		return &pb.Ack{Ok: false, Message: reason}
	}
	job.acks[req.TaskId] = convertAck(req)
	if len(job.acks) < len(job.expected) {
		s.mu.Unlock()
		return &pb.Ack{Ok: true}
	}

	cp := job.active.id
	final := job.active.final
	trigger := job.active.trigger
	startedAt := job.active.startedAt
	manifest, err := checkpoint.ValidateAcks(s.ckpt, job.id, job.graphHash, cp, job.attempt, job.lastCommitted, job.expected, job.acks, now)
	if err == nil {
		var rel string
		rel, err = s.ckpt.WriteManifest(manifest)
		if err == nil {
			s.commitCheckpointLocked(job, manifest, rel, trigger, startedAt, final, now)
			s.mu.Unlock()
			return &pb.Ack{Ok: true}
		}
	}
	reason := fmt.Sprintf("checkpoint %d commit failed: %v", cp, err)
	nowCopy := now
	_ = s.db.InsertCheckpoint(store.CheckpointRecord{
		JobID: job.id, CheckpointID: cp, Attempt: job.attempt, Status: "FAILED", Trigger: trigger,
		StartedAt: startedAt, CompletedAt: &nowCopy, DurationMs: now.Sub(startedAt).Milliseconds(), Error: reason,
	})
	s.registry.CounterAdd("streamforge_checkpoints_total", map[string]string{"job": job.id, "status": "failed"}, 1)
	if act, failed := s.failAttemptLocked(job, job.attempt, reason, now); failed {
		actions = append(actions, act)
	}
	s.mu.Unlock()
	for _, act := range actions {
		s.executeAction(act)
	}
	return &pb.Ack{Ok: false, Message: reason}
}

// commitCheckpointLocked records a committed manifest in the DB and advances job state.
func (s *Service) commitCheckpointLocked(job *jobRuntime, manifest *checkpoint.Manifest, rel, trigger string, startedAt time.Time, final bool, now time.Time) {
	cp := manifest.CheckpointID
	var maxAlign, maxSnap int64
	for _, a := range job.acks {
		if a.AlignMs > maxAlign {
			maxAlign = a.AlignMs
		}
		if a.SnapshotMs > maxSnap {
			maxSnap = a.SnapshotMs
		}
	}
	records := manifest.MainRecordsCommitted()
	completed := now
	_ = s.db.InsertCheckpoint(store.CheckpointRecord{
		JobID: job.id, CheckpointID: cp, Attempt: job.attempt, Status: "COMMITTED", Trigger: trigger,
		StartedAt: startedAt, CompletedAt: &completed, DurationMs: now.Sub(startedAt).Milliseconds(),
		AlignMs: maxAlign, SnapshotMs: maxSnap, StateBytes: manifest.SnapshotBytes(),
		RecordsCommitted: records, ManifestPath: rel,
	})
	chunks := make([]store.CommittedChunk, 0, len(manifest.SinkChunks))
	for _, c := range manifest.SinkChunks {
		chunks = append(chunks, store.CommittedChunk{
			JobID: job.id, CheckpointID: cp, TaskID: c.TaskID, Kind: c.Kind, Path: c.Path,
			Records: c.Records, Bytes: c.Bytes, SHA256: c.SHA256,
		})
	}
	_ = s.db.InsertCommittedChunks(job.id, cp, chunks)
	job.lastCommitted = cp
	job.committedRecs += records
	job.active = nil
	job.acks = map[string]checkpoint.TaskAck{}
	job.lastCkptAt = now
	job.updatedAt = now
	s.registry.CounterAdd("streamforge_checkpoints_total", map[string]string{"job": job.id, "status": "committed"}, 1)
	s.registry.CounterAdd("streamforge_records_committed_total", map[string]string{"job": job.id}, float64(records))
	s.registry.ObserveDuration("streamforge_checkpoint_duration_ms", map[string]string{"job": job.id}, now.Sub(startedAt))
	if final {
		job.finalCommitted = true
		if job.allDone() {
			s.finishJobLocked(job, now)
		} else {
			_ = s.db.UpdateJobRuntime(job.id, StateCheckpointing, job.attempt, 0, job.allExhausted, job.errMsg, nil)
		}
	} else {
		job.state = StateRunning
		_ = s.db.UpdateJobRuntime(job.id, StateRunning, job.attempt, 0, job.allExhausted, job.errMsg, nil)
	}
	log.Printf("coordinator: job %s committed checkpoint %d (attempt %d, records %d, duration %dms, final %v)",
		job.id, cp, job.attempt, records, now.Sub(startedAt).Milliseconds(), final)
}
