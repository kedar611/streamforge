package coordinator

import (
	"context"
	"fmt"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
)

// executeAction performs control-plane RPCs outside the service mutex.
func (s *Service) executeAction(a action) {
	switch a.kind {
	case "stop":
		for _, st := range a.stops {
			s.stopOnWorker(st)
		}
	case "deploy":
		s.runDeploy(a.jobID, a.attempt)
	case "trigger":
		s.runTrigger(a)
	}
}

func (s *Service) stopOnWorker(st stopTarget) {
	client, err := s.workerClient(st.address)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	_, _ = client.StopAttempt(ctx, &pb.StopAttemptRequest{JobId: st.jobID, Attempt: st.attempt})
}

func (s *Service) stopAttemptOnAll(jobID string, attempt uint64, addrs map[string]string, workerIDs []string) {
	for _, wid := range workerIDs {
		s.stopOnWorker(stopTarget{jobID: jobID, workerID: wid, address: addrs[wid], attempt: attempt})
	}
}

// runTrigger sends the checkpoint trigger to every worker hosting source tasks.
func (s *Service) runTrigger(a action) {
	for _, t := range a.targets {
		client, err := s.workerClient(t.address)
		if err != nil {
			s.failAfterAction(a.jobID, a.attempt, fmt.Sprintf("worker %s unavailable for checkpoint %d trigger: %v", t.workerID, a.cpID, err))
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		ack, err := client.TriggerCheckpoint(ctx, &pb.WorkerTriggerCheckpointRequest{
			JobId: a.jobID, Attempt: a.attempt, CheckpointId: a.cpID, Final: a.final, TaskIds: t.tasks,
		})
		cancel()
		if err != nil || (ack != nil && !ack.Ok) {
			msg := ""
			if err != nil {
				msg = err.Error()
			} else if ack != nil {
				msg = ack.Message
			}
			s.failAfterAction(a.jobID, a.attempt, fmt.Sprintf("checkpoint %d trigger failed on worker %s: %s", a.cpID, t.workerID, msg))
			return
		}
	}
}

// failAfterAction transitions a job to recovery after an asynchronous control RPC failed.
func (s *Service) failAfterAction(jobID string, attempt uint64, reason string) {
	var actions []action
	s.mu.Lock()
	if job, ok := s.jobs[jobID]; ok {
		if act, failed := s.failAttemptLocked(job, attempt, reason, time.Now()); failed {
			actions = append(actions, act)
		}
	}
	s.mu.Unlock()
	for _, act := range actions {
		s.executeAction(act)
	}
}
