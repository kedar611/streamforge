package coordinator

import (
	"fmt"
	"log"
	"time"

	"github.com/streamforge/streamforge/internal/store"
)

// failAttemptLocked fences a failed attempt, records a recovery event and schedules a new
// attempt from the latest committed checkpoint (Blueprint Page 18).
func (s *Service) failAttemptLocked(job *jobRuntime, failedAttempt uint64, reason string, now time.Time) (action, bool) {
	if job.terminal() || job.attempt != failedAttempt {
		return action{}, false
	}
	stops := map[string]stopTarget{}
	for _, wid := range job.placements {
		if _, ok := stops[wid]; !ok {
			if w, ok := s.workers[wid]; ok {
				stops[wid] = stopTarget{jobID: job.id, workerID: wid, address: w.Address, attempt: failedAttempt}
			}
		}
	}
	for _, st := range job.oldStops {
		if st.attempt == failedAttempt {
			stops[st.workerID] = st
		}
	}
	job.oldStops = nil
	stopList := make([]stopTarget, 0, len(stops))
	for _, st := range stops {
		stopList = append(stopList, st)
	}
	stopAct := action{kind: "stop", jobID: job.id, attempt: failedAttempt, stops: stopList}

	if job.active != nil {
		nowCopy := now
		_ = s.db.InsertCheckpoint(store.CheckpointRecord{
			JobID: job.id, CheckpointID: job.active.id, Attempt: job.attempt, Status: "FAILED",
			Trigger: job.active.trigger, StartedAt: job.active.startedAt, CompletedAt: &nowCopy,
			DurationMs: now.Sub(job.active.startedAt).Milliseconds(), Error: reason,
		})
		s.registry.CounterAdd("streamforge_checkpoints_total", map[string]string{"job": job.id, "status": "failed"}, 1)
		job.active = nil
	}
	job.deploying = false
	_ = s.db.EndAttempt(job.id, failedAttempt, StateFailed, reason, now)
	job.retryCount++
	maxAttempts := 10
	if job.spec != nil && job.spec.Limits.MaxAttempts > 0 {
		maxAttempts = job.spec.Limits.MaxAttempts
	}
	job.resetAttemptTracking()
	job.placements = map[string]string{}
	job.lastCkptAt = now
	s.registry.CounterAdd("streamforge_recoveries_total", map[string]string{"job": job.id}, 1)

	if job.retryCount > maxAttempts {
		job.state = StateFailed
		job.errMsg = "recovery limit exceeded: " + reason
		job.finishedAt = &now
		_ = s.db.UpdateJobRuntime(job.id, StateFailed, job.attempt, 0, false, job.errMsg, &now)
		log.Printf("coordinator: job %s FAILED after exceeding max attempts: %s", job.id, reason)
		return stopAct, true
	}

	newAttempt := failedAttempt + 1
	job.attempt = newAttempt
	job.state = StateRecovering
	job.errMsg = ""
	job.recoveryStartedAt = now
	evID, err := s.db.InsertRecovery(store.RecoveryEvent{
		JobID: job.id, FailedAttempt: failedAttempt, NewAttempt: newAttempt,
		Reason: reason, RestoreCheckpoint: job.lastCommitted, StartedAt: now,
	})
	if err == nil {
		job.recoveryEventID = evID
	}
	_ = s.db.UpsertAttempt(store.Attempt{JobID: job.id, Attempt: newAttempt, State: StateDeploying})
	_ = s.db.UpdateJobRuntime(job.id, StateRecovering, newAttempt, 0, false, "", nil)
	log.Printf("coordinator: job %s attempt %d failed (%s); scheduling recovery attempt %d from checkpoint %d",
		job.id, failedAttempt, reason, newAttempt, job.lastCommitted)
	return stopAct, true
}

// finishJobLocked marks a job FINISHED after the final checkpoint commit and all tasks DONE.
func (s *Service) finishJobLocked(job *jobRuntime, now time.Time) {
	if job.terminal() {
		return
	}
	job.state = StateFinished
	job.finishedAt = &now
	job.deploying = false
	_ = s.db.UpdateJobRuntime(job.id, StateFinished, job.attempt, 0, job.allExhausted, job.errMsg, &now)
	_ = s.db.EndAttempt(job.id, job.attempt, StateFinished, "", now)
	s.registry.CounterAdd("streamforge_jobs_finished_total", map[string]string{"job": job.id}, 1)
	log.Printf("coordinator: job %s FINISHED at attempt %d (last checkpoint %d)", job.id, job.attempt, job.lastCommitted)
}

// deployFailed handles a failure while preparing or starting an attempt. The responsible
// worker is marked dead (it re-registers on its next heartbeat if still alive), partially
// prepared tasks are fenced, and the job retries placement without burning a recovery attempt.
func (s *Service) deployFailed(jobID string, attempt uint64, workerID, reason string) {
	var stops []stopTarget
	s.mu.Lock()
	if workerID != "" {
		if wk, ok := s.workers[workerID]; ok && wk.Status == workerActive {
			wk.Status = workerDead
			_ = s.db.SetWorkerStatus(workerID, workerDead, wk.LastHB)
			s.registry.CounterAdd("streamforge_worker_failures_total", map[string]string{"worker": workerID}, 1)
			log.Printf("coordinator: worker %s marked DEAD after deploy failure: %s", workerID, reason)
		}
	}
	job, ok := s.jobs[jobID]
	if ok && job.state == StateDeploying && job.attempt == attempt && !job.terminal() {
		for wid := range uniqueWorkers(job.placements) {
			if w, ok := s.workers[wid]; ok {
				stops = append(stops, stopTarget{jobID: job.id, workerID: wid, address: w.Address, attempt: attempt})
			}
		}
		job.retryCount++
		maxAttempts := 10
		if job.spec != nil && job.spec.Limits.MaxAttempts > 0 {
			maxAttempts = job.spec.Limits.MaxAttempts
		}
		if job.retryCount > maxAttempts {
			now := time.Now()
			job.state = StateFailed
			job.errMsg = "deployment failed: " + reason
			job.finishedAt = &now
			job.deploying = false
			_ = s.db.UpdateJobRuntime(job.id, StateFailed, attempt, 0, false, job.errMsg, &now)
			_ = s.db.EndAttempt(job.id, attempt, StateFailed, job.errMsg, now)
			log.Printf("coordinator: job %s FAILED: %s", job.id, job.errMsg)
		} else {
			job.deploying = false
			job.state = StateRecovering
			job.placements = map[string]string{}
			job.resetAttemptTracking()
			job.lastCkptAt = time.Now()
			_ = s.db.UpdateJobRuntime(job.id, StateRecovering, attempt, 0, false, reason, nil)
			log.Printf("coordinator: job %s attempt %d deploy failed (%s); retrying placement", job.id, attempt, reason)
		}
	}
	s.mu.Unlock()
	for _, st := range stops {
		s.stopOnWorker(st)
	}
}

// CancelJob fences the current attempt and transitions the job to CANCELLED.
func (s *Service) CancelJob(jobID string) error {
	now := time.Now()
	s.mu.Lock()
	job, ok := s.jobs[jobID]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("job %s not found", jobID)
	}
	if job.terminal() {
		current := job.state
		s.mu.Unlock()
		return fmt.Errorf("job %s is already %s", jobID, current)
	}
	stops := map[string]stopTarget{}
	for _, wid := range job.placements {
		if w, ok := s.workers[wid]; ok {
			stops[wid] = stopTarget{jobID: job.id, workerID: wid, address: w.Address, attempt: job.attempt}
		}
	}
	for _, st := range job.oldStops {
		stops[st.workerID] = st
	}
	job.oldStops = nil
	if job.active != nil {
		nowCopy := now
		_ = s.db.InsertCheckpoint(store.CheckpointRecord{
			JobID: job.id, CheckpointID: job.active.id, Attempt: job.attempt, Status: "ABANDONED",
			Trigger: job.active.trigger, StartedAt: job.active.startedAt, CompletedAt: &nowCopy,
			DurationMs: now.Sub(job.active.startedAt).Milliseconds(), Error: "job cancelled",
		})
		job.active = nil
	}
	attempt := job.attempt
	job.state = StateCancelled
	job.errMsg = "cancelled by user"
	job.finishedAt = &now
	job.deploying = false
	_ = s.db.EndAttempt(job.id, attempt, StateCancelled, "cancelled by user", now)
	_ = s.db.UpdateJobRuntime(job.id, StateCancelled, attempt, 0, job.allExhausted, job.errMsg, &now)
	stopList := make([]stopTarget, 0, len(stops))
	for _, st := range stops {
		stopList = append(stopList, st)
	}
	s.mu.Unlock()
	if len(stopList) > 0 {
		go s.executeAction(action{kind: "stop", jobID: jobID, stops: stopList})
	}
	return nil
}
