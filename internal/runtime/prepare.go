package runtime

import (
	"context"
	"errors"
	"fmt"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/metrics"
	"github.com/streamforge/streamforge/internal/state"
	"github.com/streamforge/streamforge/internal/transport"
)

// PrepareTasks creates task instances, restores snapshots and builds channel topology.
// Workers confirm readiness before sources start (Blueprint Page 13).
func (e *Executor) PrepareTasks(req *pb.PrepareTasksRequest) *pb.PrepareTasksResponse {
	resp := &pb.PrepareTasksResponse{Results: []*pb.TaskPrepareResult{}}
	if len(req.Tasks) == 0 {
		resp.Error = "no tasks in prepare request"
		return resp
	}
	jobID := req.Tasks[0].JobId
	attempt := req.Tasks[0].Attempt
	for _, ts := range req.Tasks {
		if ts.JobId != jobID || ts.Attempt != attempt {
			resp.Error = "mixed job/attempt in prepare request"
			return resp
		}
	}

	e.mu.Lock()
	if old, ok := e.jobs[jobID]; ok {
		if old.attempt >= attempt {
			e.mu.Unlock()
			resp.Error = fmt.Sprintf("stale attempt %d for job %s (current %d)", attempt, jobID, old.attempt)
			return resp
		}
		delete(e.jobs, jobID)
		go e.stopExecution(old)
	}
	ctx, cancel := context.WithCancel(context.Background())
	je := &jobExecution{
		jobID: jobID, attempt: attempt, ctx: ctx, cancel: cancel,
		tasks: map[string]*taskInstance{}, inputQueues: map[string]*transport.LocalChannel{},
	}

	for _, spec := range req.Tasks {
		if _, dup := je.tasks[spec.TaskId]; dup {
			e.mu.Unlock()
			return prepareFail(je, resp, fmt.Errorf("duplicate task id %s", spec.TaskId))
		}
		t, err := e.newTaskInstance(je, spec)
		if err != nil {
			e.mu.Unlock()
			return prepareFail(je, resp, fmt.Errorf("task %s: %w", spec.TaskId, err))
		}
		je.tasks[spec.TaskId] = t
		if err := e.prepareTask(t); err != nil {
			e.mu.Unlock()
			return prepareFail(je, resp, fmt.Errorf("task %s: %w", spec.TaskId, err))
		}
		resp.Results = append(resp.Results, &pb.TaskPrepareResult{TaskId: spec.TaskId, Ok: true})
	}

	for _, spec := range req.Tasks {
		t := je.tasks[spec.TaskId]
		for _, out := range spec.Outputs {
			var ch transport.Channel
			if _, local := je.tasks[out.ToTask]; local {
				q, ok := je.inputQueues[out.ChannelId]
				if !ok {
					e.mu.Unlock()
					return prepareFail(je, resp, fmt.Errorf("output %s targets local task %s without an input channel", out.ChannelId, out.ToTask))
				}
				ch = q
			} else {
				client, err := e.getClient(out.Address)
				if err != nil {
					e.mu.Unlock()
					return prepareFail(je, resp, fmt.Errorf("output %s: %w", out.ChannelId, err))
				}
				taskRef := t
				channelID := out.ChannelId
				sender := transport.NewRemoteSender(client, t.jobID, t.attempt, channelID, t.taskID, out.ToTask, e.queueCfg, func(err error) {
					taskRef.fail(fmt.Errorf("remote channel %s: %w", channelID, err))
				})
				ch = sender
			}
			t.outputs = append(t.outputs, &outputEdge{spec: out, channel: ch, stream: outputStream(out)})
		}
	}
	e.jobs[jobID] = je
	e.mu.Unlock()
	resp.Ok = true
	return resp
}

func prepareFail(je *jobExecution, resp *pb.PrepareTasksResponse, err error) *pb.PrepareTasksResponse {
	resp.Ok = false
	resp.Error = err.Error()
	abortJob(je)
	return resp
}

func abortJob(je *jobExecution) {
	je.cancel()
	for _, q := range je.inputQueues {
		_ = q.Close()
	}
	for _, t := range je.tasks {
		for _, ed := range t.outputs {
			_ = ed.channel.Close()
		}
	}
}

func (e *Executor) newTaskInstance(je *jobExecution, spec *pb.TaskSpec) (*taskInstance, error) {
	if spec.TaskId == "" {
		return nil, errors.New("empty task id")
	}
	t := &taskInstance{
		exec: e, job: je, spec: spec,
		jobID: spec.JobId, attempt: spec.Attempt, taskID: spec.TaskId, graphHash: spec.GraphHash,
		status: StatusPrepared, backend: state.NewMemoryBackend(), store: checkpoint.NewStore(e.dataDir),
		metrics: metrics.NewTaskMetrics(), srcCtrl: make(chan sourceCtrlMsg, 8), incomplete: map[int]bool{},
		sideKind: spec.SideKind,
	}
	t.taskWM.Store(core.NoWatermark)
	t.lastOutWM.Store(core.NoWatermark)
	t.emitter = newTaskEmitter(t)
	for _, in := range spec.Inputs {
		if in.ChannelId == "" {
			return nil, errors.New("input with empty channel id")
		}
		if _, exists := je.inputQueues[in.ChannelId]; exists {
			return nil, fmt.Errorf("duplicate input channel %s", in.ChannelId)
		}
		q := transport.NewLocalChannel(in.ChannelId, e.queueCfg)
		je.inputQueues[in.ChannelId] = q
		t.inputs = append(t.inputs, &inputState{msgCh: make(chan inMsg, 1),
			channelID: in.ChannelId, fromTask: in.FromTask, port: int(in.Port), inputQueue: q, lastWM: core.NoWatermark,
		})
	}
	return t, nil
}
