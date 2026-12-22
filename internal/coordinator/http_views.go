package coordinator

import (
	"time"

	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/runtime"
)

// JobSummary is the job list/detail shape returned by the REST API.
type JobSummary struct {
	ID                      string     `json:"id"`
	State                   string     `json:"state"`
	Attempt                 uint64     `json:"attempt"`
	Parallelism             int        `json:"parallelism"`
	GraphHash               string     `json:"graph_hash"`
	CreatedAt               time.Time  `json:"created_at"`
	UpdatedAt               time.Time  `json:"updated_at"`
	FinishedAt              *time.Time `json:"finished_at,omitempty"`
	Error                   string     `json:"error,omitempty"`
	ActiveCheckpoint        uint64     `json:"active_checkpoint"`
	Exhausted               bool       `json:"exhausted"`
	FinalCommitted          bool       `json:"final_committed"`
	LastCommittedCheckpoint uint64     `json:"last_committed_checkpoint"`
	CommittedRecords        int64      `json:"committed_records"`
	RetryCount              int        `json:"retry_count"`
	TasksTotal              int        `json:"tasks_total"`
	TasksDone               int        `json:"tasks_done"`
}

// TaskView exposes physical task placement and live runtime metrics.
type TaskView struct {
	TaskID       string                `json:"task_id"`
	NodeID       string                `json:"node_id"`
	Kind         string                `json:"kind"`
	OperatorType string                `json:"operator_type"`
	Index        int                   `json:"index"`
	Parallelism  int                   `json:"parallelism"`
	WorkerID     string                `json:"worker_id"`
	Status       string                `json:"status"`
	Error        string                `json:"error,omitempty"`
	Metrics      *runtime.TaskSnapshot `json:"metrics,omitempty"`
}

// TaskWatermark is per-task event-time progress.
type TaskWatermark struct {
	TaskID          string `json:"task_id"`
	WorkerID        string `json:"worker_id"`
	OperatorType    string `json:"operator_type"`
	Watermark       int64  `json:"watermark"`
	EventsRead      int64  `json:"events_read"`
	EventsProcessed int64  `json:"events_processed"`
}

// EventTimeHealth summarizes watermark progress and late/reject counters.
type EventTimeHealth struct {
	SourceWatermarks []TaskWatermark `json:"source_watermarks"`
	MinWatermark     int64           `json:"min_watermark"`
	LateAccepted     int64           `json:"late_accepted"`
	LateRejected     int64           `json:"late_rejected"`
	Rejected         int64           `json:"rejected"`
}

// JobDetail is the GET /api/v1/jobs/{id} response.
type JobDetail struct {
	JobSummary
	SpecYAML  string          `json:"spec_yaml"`
	EventTime EventTimeHealth `json:"event_time"`
	Tasks     []TaskView      `json:"tasks"`
}

// GraphView is the GET /api/v1/jobs/{id}/graph response for the Live DAG panel.
type GraphView struct {
	JobID       string           `json:"job_id"`
	GraphHash   string           `json:"graph_hash"`
	Parallelism int              `json:"parallelism"`
	Attempt     uint64           `json:"attempt"`
	State       string           `json:"state"`
	Nodes       []graph.PlanNode `json:"nodes"`
	Edges       []graph.PlanEdge `json:"edges"`
	Tasks       []TaskView       `json:"tasks"`
}

func summaryOf(j *jobRuntime) JobSummary {
	done, total := 0, 0
	if j.plan != nil {
		total = len(j.plan.Tasks)
		for _, t := range j.plan.Tasks {
			if j.taskStatus[t.ID] == runtime.StatusDone {
				done++
			}
		}
	}
	return JobSummary{
		ID: j.id, State: j.state, Attempt: j.attempt, Parallelism: specParallelism(j),
		GraphHash: j.graphHash, CreatedAt: j.createdAt, UpdatedAt: j.updatedAt, FinishedAt: j.finishedAt,
		Error: j.errMsg, ActiveCheckpoint: j.activeCheckpointID(), Exhausted: j.allExhausted,
		FinalCommitted: j.finalCommitted, LastCommittedCheckpoint: j.lastCommitted,
		CommittedRecords: j.committedRecs, RetryCount: j.retryCount, TasksTotal: total, TasksDone: done,
	}
}

func specParallelism(j *jobRuntime) int {
	if j.plan != nil {
		return j.plan.Parallelism
	}
	return 0
}

func taskViewsLocked(j *jobRuntime) []TaskView {
	if j.plan == nil {
		return []TaskView{}
	}
	out := make([]TaskView, 0, len(j.plan.Tasks))
	for _, t := range j.plan.Tasks {
		status := j.taskStatus[t.ID]
		if snap := j.taskMetrics[t.ID]; status == "" && snap != nil && snap.Status != "" {
			status = snap.Status
		}
		if status == "" {
			if j.placements[t.ID] != "" {
				status = "PENDING"
			} else {
				status = "UNPLACED"
			}
		}
		out = append(out, TaskView{
			TaskID: t.ID, NodeID: t.NodeID, Kind: t.Kind, OperatorType: t.OperatorType,
			Index: t.Index, Parallelism: t.Parallelism, WorkerID: j.placements[t.ID],
			Status: status, Error: j.taskErr[t.ID], Metrics: j.taskMetrics[t.ID],
		})
	}
	return out
}
