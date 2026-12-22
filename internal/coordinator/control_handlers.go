package coordinator

import (
	"encoding/json"
	"fmt"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/runtime"
	"github.com/streamforge/streamforge/internal/store"
)

func (s *Service) handleRegister(req *pb.RegisterWorkerRequest) *pb.RegisterWorkerResponse {
	now := time.Now()
	slots := int(req.Slots)
	if slots <= 0 {
		slots = 4
	}
	s.mu.Lock()
	regAt := now
	if existing, ok := s.workers[req.WorkerId]; ok {
		regAt = existing.RegisteredAt
	}
	w := &workerState{
		ID: req.WorkerId, Address: req.Address, Slots: slots, Status: workerActive,
		RegisteredAt: regAt, LastHB: now,
	}
	s.workers[w.ID] = w
	_ = s.db.UpsertWorker(store.Worker{
		ID: w.ID, Address: w.Address, Slots: w.Slots, Status: w.Status,
		RegisteredAt: w.RegisteredAt, LastHeartbeatAt: w.LastHB,
	})
	s.mu.Unlock()
	return &pb.RegisterWorkerResponse{WorkerId: req.WorkerId, HeartbeatIntervalMs: 1000}
}

func (s *Service) handleHeartbeat(req *pb.HeartbeatRequest) *pb.HeartbeatResponse {
	now := time.Now()
	s.mu.Lock()
	w, ok := s.workers[req.WorkerId]
	if !ok {
		s.mu.Unlock()
		return &pb.HeartbeatResponse{Ok: false, Message: "worker not registered"}
	}
	w.LastHB = now
	w.Status = workerActive
	_ = s.db.TouchWorkerHeartbeat(req.WorkerId, now)
	s.registry.CounterAdd("streamforge_worker_heartbeats_total", map[string]string{"worker": req.WorkerId}, 1)
	for _, tm := range req.Tasks {
		job, ok := s.jobs[tm.JobId]
		if !ok || job.attempt != tm.Attempt || job.terminal() {
			continue
		}
		if _, known := job.expected[tm.TaskId]; !known {
			continue
		}
		var snap runtime.TaskSnapshot
		if err := json.Unmarshal([]byte(tm.MetricsJson), &snap); err != nil {
			continue
		}
		job.taskMetrics[tm.TaskId] = &snap
	}
	s.mu.Unlock()
	return &pb.HeartbeatResponse{Ok: true}
}

func (s *Service) handleReportStatus(req *pb.TaskStatusReport) *pb.Ack {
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
		return &pb.Ack{Ok: true}
	}
	if _, known := job.expected[req.TaskId]; !known {
		s.mu.Unlock()
		return &pb.Ack{Ok: false, Message: "unknown task"}
	}
	switch req.Status {
	case "INPUT_EXHAUSTED":
		if job.expected[req.TaskId] == "source" {
			job.exhausted[req.TaskId] = true
			all := true
			for _, id := range job.sourceTasks() {
				if !job.exhausted[id] {
					all = false
					break
				}
			}
			if all && !job.allExhausted {
				job.allExhausted = true
				_ = s.db.UpdateJobRuntime(job.id, job.state, job.attempt, job.activeCheckpointID(), true, job.errMsg, job.finishedAt)
			}
		}
	case runtime.StatusDone:
		job.taskStatus[req.TaskId] = runtime.StatusDone
		delete(job.taskErr, req.TaskId)
		if job.state == StateCheckpointing && job.finalCommitted && job.allDone() {
			s.finishJobLocked(job, now)
		}
	case runtime.StatusFailed:
		job.taskStatus[req.TaskId] = runtime.StatusFailed
		job.taskErr[req.TaskId] = req.Error
		reason := fmt.Sprintf("task %s failed: %s", req.TaskId, req.Error)
		if act, ok := s.failAttemptLocked(job, job.attempt, reason, now); ok {
			actions = append(actions, act)
		}
	}
	s.mu.Unlock()
	for _, act := range actions {
		s.executeAction(act)
	}
	return &pb.Ack{Ok: true}
}
