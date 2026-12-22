package runtime

import (
	"context"
	"errors"
	"fmt"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
)

// StartTasks launches all prepared task goroutines for the attempt.
func (e *Executor) StartTasks(jobID string, attempt uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	je, ok := e.jobs[jobID]
	if !ok {
		return fmt.Errorf("job %s attempt %d not prepared", jobID, attempt)
	}
	if je.attempt != attempt {
		return fmt.Errorf("stale start for job %s: attempt %d (current %d)", jobID, attempt, je.attempt)
	}
	if je.started {
		return nil
	}
	je.started = true
	for _, t := range je.tasks {
		t.ctx, t.cancel = context.WithCancel(je.ctx)
		e.wg.Add(1)
		go func(task *taskInstance) {
			defer e.wg.Done()
			e.runTask(task, je)
		}(t)
	}
	return nil
}

func (e *Executor) runTask(t *taskInstance, je *jobExecution) {
	var err error
	switch t.spec.TaskKind {
	case "source":
		err = t.runSource()
	case "operator":
		err = t.runOperator()
	case "sink":
		err = t.runSink()
	default:
		err = fmt.Errorf("unknown task kind %q", t.spec.TaskKind)
	}
	if err != nil {
		if je.stopping.Load() {
			t.setStatus(StatusStopped)
			return
		}
		if fe := t.fatalErr(); fe != nil {
			if taskID, attempt, ok := t.claimReport(true, fe); ok {
				e.hooks.ReportStatus(t.jobID, attempt, taskID, StatusFailed, fe.Error())
			}
			return
		}
		if errors.Is(err, context.Canceled) {
			t.setStatus(StatusStopped)
			return
		}
		t.fail(err)
		if fe := t.fatalErr(); fe != nil {
			err = fe
		}
		if taskID, attempt, ok := t.claimReport(true, err); ok {
			e.hooks.ReportStatus(t.jobID, attempt, taskID, StatusFailed, err.Error())
		}
		return
	}
	if taskID, attempt, ok := t.claimReport(false, nil); ok {
		e.hooks.ReportStatus(t.jobID, attempt, taskID, StatusDone, "")
	}
	// Do not close output channels here: queued envelopes (e.g. barriers and END) may
	// still be draining under backpressure. Channels are closed only after every task
	// of the attempt finished (or when the attempt is fenced by StopAttempt).
	e.maybeCleanupJob(je)
}

// maybeCleanupJob releases an execution once every task reached DONE.
func (e *Executor) maybeCleanupJob(je *jobExecution) {
	e.mu.Lock()
	if e.jobs[je.jobID] != je {
		e.mu.Unlock()
		return
	}
	allDone := true
	for _, t := range je.tasks {
		if t.getStatus() != StatusDone {
			allDone = false
			break
		}
	}
	if allDone {
		delete(e.jobs, je.jobID)
	}
	e.mu.Unlock()
	if allDone {
		go e.stopExecutionGraceful(je)
	}
}

// TriggerCheckpoint delivers a checkpoint trigger to source tasks on this worker.
func (e *Executor) TriggerCheckpoint(req *pb.WorkerTriggerCheckpointRequest) error {
	e.mu.Lock()
	je, ok := e.jobs[req.JobId]
	if !ok {
		e.mu.Unlock()
		return fmt.Errorf("job %s attempt %d not prepared on worker %s", req.JobId, req.Attempt, e.workerID)
	}
	if je.attempt != req.Attempt {
		e.mu.Unlock()
		return fmt.Errorf("stale checkpoint trigger: attempt %d (current %d)", req.Attempt, je.attempt)
	}
	tasks := make([]*taskInstance, 0, len(req.TaskIds))
	for _, id := range req.TaskIds {
		t, ok := je.tasks[id]
		if !ok {
			e.mu.Unlock()
			return fmt.Errorf("unknown task %s on worker %s", id, e.workerID)
		}
		if t.spec.TaskKind != "source" {
			e.mu.Unlock()
			return fmt.Errorf("task %s is not a source task", id)
		}
		tasks = append(tasks, t)
	}
	ctx := je.ctx
	e.mu.Unlock()

	msg := sourceCtrlMsg{checkpointID: req.CheckpointId, final: req.Final}
	for _, t := range tasks {
		select {
		case t.srcCtrl <- msg:
		case <-ctx.Done():
			return errors.New("attempt stopped before checkpoint trigger delivered")
		case <-time.After(2 * time.Second):
			return fmt.Errorf("source task %s control queue full", t.taskID)
		}
	}
	return nil
}

// StopAttempt fences and stops all tasks of the given attempt.
func (e *Executor) StopAttempt(jobID string, attempt uint64) error {
	e.mu.Lock()
	je, ok := e.jobs[jobID]
	if !ok {
		e.mu.Unlock()
		return nil
	}
	if attempt < je.attempt {
		e.mu.Unlock()
		return fmt.Errorf("stale stop request for attempt %d (current %d)", attempt, je.attempt)
	}
	delete(e.jobs, jobID)
	e.mu.Unlock()
	e.stopExecution(je)
	return nil
}

func (e *Executor) stopExecution(je *jobExecution) {
	e.stopExecutionWith(je, false)
}

// stopExecutionGraceful drains outbound remote channels before closing them so that
// envelopes still queued for tasks on other workers (barriers, END) are not lost.
func (e *Executor) stopExecutionGraceful(je *jobExecution) {
	e.stopExecutionWith(je, true)
}

func (e *Executor) stopExecutionWith(je *jobExecution, graceful bool) {
	if je.stopping.Swap(true) {
		return
	}
	je.cancel()
	for _, q := range je.inputQueues {
		_ = q.Close()
	}
	for _, t := range je.tasks {
		if t.cancel != nil {
			t.cancel()
		}
		for _, ed := range t.outputs {
			if graceful {
				if gs, ok := ed.channel.(interface{ CloseGraceful(time.Duration) error }); ok {
					_ = gs.CloseGraceful(30 * time.Second)
					continue
				}
			}
			_ = ed.channel.Close()
		}
	}
}
