package coordinator

import (
	"context"
	"fmt"
	"log"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/store"
)

// runDeploy fences old attempts, prepares tasks (with restore artifacts) and starts them.
func (s *Service) runDeploy(jobID string, attempt uint64) {
	s.mu.Lock()
	job, ok := s.jobs[jobID]
	if !ok || job.state != StateDeploying || job.attempt != attempt || !job.deploying {
		s.mu.Unlock()
		return
	}
	placements := copyStringMap(job.placements)
	plan := job.plan
	graphHash := job.graphHash
	oldStops := append([]stopTarget(nil), job.oldStops...)
	job.oldStops = nil
	var manifest *checkpoint.Manifest
	if job.lastCommitted > 0 {
		m, err := s.ckpt.ReadManifest(job.id, job.lastCommitted)
		if err != nil {
			current := job.lastCommitted
			s.mu.Unlock()
			s.deployFailed(jobID, attempt, "", fmt.Sprintf("read restore manifest %d: %v", current, err))
			return
		}
		if m.GraphHash != graphHash {
			s.mu.Unlock()
			s.deployFailed(jobID, attempt, "", "incompatible snapshot graph hash: job definition changed")
			return
		}
		manifest = m
	}
	addrs := map[string]string{}
	for wid := range uniqueWorkers(placements) {
		if w, ok := s.workers[wid]; ok {
			addrs[wid] = w.Address
		}
	}
	s.mu.Unlock()

	for _, st := range oldStops {
		s.stopOnWorker(st)
	}

	byWorker := map[string][]*pb.TaskSpec{}
	for _, t := range plan.Tasks {
		wid := placements[t.ID]
		byWorker[wid] = append(byWorker[wid], buildTaskSpec(jobID, attempt, graphHash, t, placements, addrs, s.cfg.DataDir, manifest))
	}
	workerIDs := sortedKeys(byWorker)
	for _, wid := range workerIDs {
		client, err := s.workerClient(addrs[wid])
		if err != nil {
			s.deployFailed(jobID, attempt, wid, fmt.Sprintf("worker %s unavailable: %v", wid, err))
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		resp, err := client.PrepareTasks(ctx, &pb.PrepareTasksRequest{Tasks: byWorker[wid]})
		cancel()
		if err != nil {
			s.deployFailed(jobID, attempt, wid, fmt.Sprintf("prepare on worker %s failed: %v", wid, err))
			return
		}
		if resp == nil || !resp.Ok {
			msg := "empty response"
			if resp != nil {
				msg = resp.Error
			}
			s.deployFailed(jobID, attempt, "", fmt.Sprintf("prepare rejected by worker %s: %s", wid, msg))
			return
		}
	}

	s.mu.Lock()
	job, ok = s.jobs[jobID]
	stillValid := ok && job.state == StateDeploying && job.attempt == attempt && !job.terminal()
	s.mu.Unlock()
	if !stillValid {
		s.stopAttemptOnAll(jobID, attempt, addrs, workerIDs)
		return
	}
	for _, wid := range workerIDs {
		client, err := s.workerClient(addrs[wid])
		if err != nil {
			s.deployFailed(jobID, attempt, wid, fmt.Sprintf("worker %s unavailable at start: %v", wid, err))
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		ack, err := client.StartTasks(ctx, &pb.StartTasksRequest{JobId: jobID, Attempt: attempt})
		cancel()
		if err != nil || (ack != nil && !ack.Ok) {
			msg := ""
			if err != nil {
				msg = err.Error()
			} else if ack != nil {
				msg = ack.Message
			}
			s.deployFailed(jobID, attempt, wid, fmt.Sprintf("start on worker %s failed: %s", wid, msg))
			return
		}
	}

	now := time.Now()
	s.mu.Lock()
	job, ok = s.jobs[jobID]
	if !ok || job.state != StateDeploying || job.attempt != attempt || job.terminal() {
		s.mu.Unlock()
		s.stopAttemptOnAll(jobID, attempt, addrs, workerIDs)
		return
	}
	job.state = StateRunning
	job.deploying = false
	job.lastCkptAt = now
	job.attemptStartedAt = now
	_ = s.db.UpsertAttempt(store.Attempt{JobID: jobID, Attempt: attempt, State: StateRunning, StartedAt: &now})
	_ = s.db.UpdateJobRuntime(jobID, StateRunning, attempt, 0, job.allExhausted, job.errMsg, nil)
	if job.recoveryEventID != 0 {
		dur := now.Sub(job.recoveryStartedAt).Milliseconds()
		_ = s.db.CompleteRecovery(job.recoveryEventID, now, dur)
		job.recoveryEventID = 0
		log.Printf("coordinator: job %s recovered to RUNNING at attempt %d in %dms (restore checkpoint %d)",
			jobID, attempt, dur, job.lastCommitted)
	}
	s.mu.Unlock()
}
