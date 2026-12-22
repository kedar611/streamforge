package coordinator

import (
	"log"
	"time"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/store"
)

func (s *Service) loadWorkers() error {
	list, err := s.db.ListWorkers()
	if err != nil {
		return err
	}
	for _, w := range list {
		s.workers[w.ID] = &workerState{
			ID: w.ID, Address: w.Address, Slots: w.Slots, Status: workerDead,
			RegisteredAt: w.RegisteredAt, LastHB: w.LastHeartbeatAt,
		}
		_ = s.db.SetWorkerStatus(w.ID, workerDead, w.LastHeartbeatAt)
	}
	return nil
}

func (s *Service) loadJobs() error {
	jobs, err := s.db.ListJobs()
	if err != nil {
		return err
	}
	now := time.Now()
	for _, dj := range jobs {
		spec, perr := graph.Parse([]byte(dj.SpecJSON))
		var plan *graph.Plan
		if perr == nil {
			plan, perr = graph.BuildPlan(spec.Normalize())
		}
		manifests, merr := s.ckpt.ListManifests(dj.ID)
		if merr == nil {
			merr = checkpoint.ValidateChain(manifests, dj.ID, dj.GraphHash)
		}
		j := &jobRuntime{
			id: dj.ID, spec: spec, plan: plan, graphHash: dj.GraphHash, specJSON: dj.SpecJSON,
			state: dj.State, attempt: dj.Attempt, errMsg: dj.Error,
			createdAt: dj.CreatedAt, updatedAt: dj.UpdatedAt, finishedAt: dj.FinishedAt,
			lastCkptAt: now, nextCP: 1, placements: map[string]string{},
		}
		if plan != nil {
			j.expected = plan.ExpectedKinds()
		}
		j.resetAttemptTracking()
		if merr == nil {
			for _, m := range manifests {
				j.committedRecs += m.MainRecordsCommitted()
			}
			if len(manifests) > 0 {
				j.lastCommitted = manifests[len(manifests)-1].CheckpointID
				j.nextCP = j.lastCommitted + 1
			}
		}
		if dbMax, err := s.db.MaxCheckpointID(dj.ID); err == nil && dbMax+1 > j.nextCP {
			j.nextCP = dbMax + 1
		}
		s.jobs[dj.ID] = j
		if perr != nil || merr != nil {
			reason := "invalid job state on coordinator restart"
			if perr != nil {
				reason = "job spec invalid: " + perr.Error()
			} else {
				reason = "manifest chain invalid: " + merr.Error()
			}
			j.state = StateFailed
			j.errMsg = reason
			j.finishedAt = &now
			_ = s.db.UpdateJobRuntime(j.id, StateFailed, j.attempt, 0, false, reason, &now)
			continue
		}
		if j.terminal() {
			continue
		}
		if j.state == StateValidated && j.attempt == 0 {
			continue
		}
		// Non-terminal job interrupted by coordinator restart: fence the old attempt and recover.
		failedAttempt := j.attempt
		newAttempt := failedAttempt + 1
		j.oldStops = append(j.oldStops, s.stopTargetsForAttempt(dj.ID, failedAttempt)...)
		j.placements = map[string]string{}
		j.active = nil
		j.state = StateRecovering
		j.attempt = newAttempt
		j.retryCount = 0
		j.recoveryStartedAt = now
		j.resetAttemptTracking()
		j.lastCkptAt = now
		evID, err := s.db.InsertRecovery(store.RecoveryEvent{
			JobID: dj.ID, FailedAttempt: failedAttempt, NewAttempt: newAttempt,
			Reason: "coordinator_restart", RestoreCheckpoint: j.lastCommitted, StartedAt: now,
		})
		if err == nil {
			j.recoveryEventID = evID
		}
		_ = s.db.EndAttempt(dj.ID, failedAttempt, StateFailed, "coordinator_restart", now)
		_ = s.db.UpsertAttempt(store.Attempt{JobID: dj.ID, Attempt: newAttempt, State: StateDeploying})
		_ = s.db.UpdateJobRuntime(dj.ID, StateRecovering, newAttempt, 0, false, "", nil)
		log.Printf("coordinator: job %s interrupted at attempt %d; scheduled recovery attempt %d from checkpoint %d",
			dj.ID, failedAttempt, newAttempt, j.lastCommitted)
	}
	return nil
}

func (s *Service) stopTargetsForAttempt(jobID string, attempt uint64) []stopTarget {
	assignments, err := s.db.ListAssignments(jobID, attempt)
	if err != nil {
		return nil
	}
	seen := map[string]bool{}
	var out []stopTarget
	for _, a := range assignments {
		if seen[a.WorkerID] {
			continue
		}
		seen[a.WorkerID] = true
		addr := ""
		if w, ok := s.workers[a.WorkerID]; ok {
			addr = w.Address
		}
		if addr != "" {
			out = append(out, stopTarget{jobID: jobID, workerID: a.WorkerID, address: addr, attempt: attempt})
		}
	}
	return out
}
