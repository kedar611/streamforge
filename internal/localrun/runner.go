package localrun

import (
	"context"
	"fmt"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/runtime"
	"github.com/streamforge/streamforge/internal/transport"
)

// Run executes a finite job locally and returns after the final checkpoint is committed
// and every task reported DONE.
func Run(ctx context.Context, spec *graph.JobSpec, dataDir string, queueCfg transport.QueueConfig) (*Result, error) {
	norm := spec.Normalize()
	if err := graph.Validate(norm); err != nil {
		return nil, err
	}
	plan, err := graph.BuildPlan(norm)
	if err != nil {
		return nil, err
	}
	// Local runs always start at checkpoint 1. Never overwrite an earlier run.
	prior, err := checkpoint.NewStore(dataDir).ListManifests(norm.Job)
	if err != nil {
		return nil, fmt.Errorf("inspect previous commits: %w", err)
	}
	if len(prior) > 0 {
		return nil, fmt.Errorf("job %q already has committed output. Choose a fresh -data-dir or job ID", norm.Job)
	}
	expected := plan.ExpectedKinds()
	var sourceTasks []string
	for _, t := range plan.Tasks {
		if t.Kind == "source" {
			sourceTasks = append(sourceTasks, t.ID)
		}
	}
	if len(sourceTasks) == 0 {
		return nil, fmt.Errorf("job has no source tasks")
	}
	st := &runState{
		store: checkpoint.NewStore(dataDir), plan: plan, expected: expected, sourceTasks: sourceTasks,
		acks: map[string]checkpoint.TaskAck{}, statuses: map[string]string{}, exhausted: map[string]bool{},
		nextCP: 1, lastCkptAt: time.Now(),
	}
	d := &driver{ackCh: make(chan *pb.CheckpointAck, 1024), statusCh: make(chan statusEvent, 1024)}
	exec := runtime.NewExecutor("local", dataDir, d, queueCfg)
	defer exec.Close()
	prep := exec.PrepareTasks(&pb.PrepareTasksRequest{Tasks: buildLocalTasks(plan, dataDir)})
	if !prep.Ok {
		return nil, fmt.Errorf("prepare tasks: %s", prep.Error)
	}
	if err := exec.StartTasks(plan.JobID, localAttempt); err != nil {
		return nil, err
	}

	start := time.Now()
	interval := time.Duration(norm.Checkpoint.IntervalMs) * time.Millisecond
	timeout := time.Duration(norm.Checkpoint.TimeoutMs) * time.Millisecond
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()

	for {
		if st.finalCommit && st.allDone() {
			return st.result(plan.JobID, plan.GraphHash, start), nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case ev := <-d.statusCh:
			switch ev.status {
			case runtime.StatusFailed:
				return nil, fmt.Errorf("task %s failed: %s", ev.taskID, ev.errMsg)
			case "INPUT_EXHAUSTED":
				st.exhausted[ev.taskID] = true
				if len(st.exhausted) == len(sourceTasks) {
					st.allExhausted = true
				}
			case runtime.StatusDone:
				st.statuses[ev.taskID] = runtime.StatusDone
			}
		case ack := <-d.ackCh:
			if st.inFlight == nil || ack.CheckpointId != st.inFlight.id || ack.Attempt != localAttempt {
				return nil, fmt.Errorf("unexpected checkpoint ack (cp=%d attempt=%d task=%s)", ack.CheckpointId, ack.Attempt, ack.TaskId)
			}
			if ack.Error != "" {
				return nil, fmt.Errorf("task %s checkpoint error: %s", ack.TaskId, ack.Error)
			}
			if _, dup := st.acks[ack.TaskId]; dup {
				return nil, fmt.Errorf("duplicate checkpoint ack from %s", ack.TaskId)
			}
			st.acks[ack.TaskId] = convertAck(ack)
			if len(st.acks) == len(expected) {
				manifest, err := checkpoint.ValidateAcks(st.store, plan.JobID, plan.GraphHash, st.inFlight.id, localAttempt, st.lastCommit, expected, st.acks, time.Now())
				if err != nil {
					return nil, fmt.Errorf("checkpoint %d validation: %w", st.inFlight.id, err)
				}
				if _, err := st.store.WriteManifest(manifest); err != nil {
					return nil, fmt.Errorf("commit manifest %d: %w", st.inFlight.id, err)
				}
				st.manifests = append(st.manifests, manifest)
				st.lastCommit = st.inFlight.id
				st.finalCommit = st.inFlight.final
				st.inFlight = nil
				st.acks = map[string]checkpoint.TaskAck{}
				st.lastCkptAt = time.Now()
			}
		case <-ticker.C:
			if st.inFlight != nil {
				if time.Since(st.inFlight.started) > timeout {
					return nil, fmt.Errorf("checkpoint %d timed out after %s", st.inFlight.id, timeout)
				}
				continue
			}
			if st.finalCommit {
				continue
			}
			final := st.allExhausted
			if !final && time.Since(st.lastCkptAt) < interval {
				continue
			}
			id := st.nextCP
			st.nextCP++
			st.inFlight = &cpState{id: id, final: final, started: time.Now()}
			if err := exec.TriggerCheckpoint(&pb.WorkerTriggerCheckpointRequest{
				JobId: plan.JobID, Attempt: localAttempt, CheckpointId: id, Final: final, TaskIds: sourceTasks,
			}); err != nil {
				return nil, fmt.Errorf("trigger checkpoint %d: %w", id, err)
			}
		}
	}
}
