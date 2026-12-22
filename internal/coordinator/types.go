// Package coordinator implements the control plane: worker registry, job lifecycle,
// checkpoint supervision, fenced recovery, the SQLite metadata DB, REST API and metrics
// (Blueprint Pages 13, 17, 18 and 20).
package coordinator

import (
	"time"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/runtime"
)

// Job lifecycle states (Blueprint Page 13).
const (
	StateCreated       = "CREATED"
	StateValidated     = "VALIDATED"
	StateDeploying     = "DEPLOYING"
	StateRunning       = "RUNNING"
	StateCheckpointing = "CHECKPOINTING"
	StateRecovering    = "RECOVERING"
	StateFinished      = "FINISHED"
	StateFailed        = "FAILED"
	StateCancelled     = "CANCELLED"
)

const (
	workerActive = "ACTIVE"
	workerDead   = "DEAD"
)

// Config configures the coordinator service.
type Config struct {
	DataDir          string
	GRPCAddr         string
	HTTPAddr         string
	DashboardDir     string
	HeartbeatTimeout time.Duration
	Version          string
}

type workerState struct {
	ID           string
	Address      string
	Slots        int
	Status       string
	RegisteredAt time.Time
	LastHB       time.Time
}

type cpInFlight struct {
	id        uint64
	final     bool
	trigger   string
	startedAt time.Time
}

type stopTarget struct {
	jobID    string
	workerID string
	address  string
	attempt  uint64
}

type triggerTarget struct {
	workerID string
	address  string
	tasks    []string
}

type action struct {
	kind    string // stop | deploy | trigger
	jobID   string
	attempt uint64
	stops   []stopTarget
	targets []triggerTarget
	cpID    uint64
	final   bool
}

type jobRuntime struct {
	id        string
	spec      *graph.JobSpec
	plan      *graph.Plan
	graphHash string
	specJSON  string

	state      string
	attempt    uint64
	deploying  bool
	errMsg     string
	createdAt  time.Time
	updatedAt  time.Time
	finishedAt *time.Time

	lastCommitted  uint64
	nextCP         uint64
	active         *cpInFlight
	acks           map[string]checkpoint.TaskAck
	expected       map[string]string
	placements     map[string]string // taskID -> workerID
	taskStatus     map[string]string
	taskErr        map[string]string
	taskMetrics    map[string]*runtime.TaskSnapshot
	exhausted      map[string]bool
	allExhausted   bool
	finalCommitted bool
	committedRecs  int64

	retryCount        int
	recoveryEventID   int64
	recoveryStartedAt time.Time
	oldStops          []stopTarget
	lastCkptAt        time.Time
	attemptStartedAt  time.Time

	lastSampleAt        time.Time
	lastSampleProcessed int64
}

func (j *jobRuntime) terminal() bool {
	return j.state == StateFinished || j.state == StateFailed || j.state == StateCancelled
}

func (j *jobRuntime) sourceTasks() []string {
	var ids []string
	for _, t := range j.plan.Tasks {
		if t.Kind == "source" {
			ids = append(ids, t.ID)
		}
	}
	return ids
}

func (j *jobRuntime) allDone() bool {
	for id := range j.expected {
		if j.taskStatus[id] != runtime.StatusDone {
			return false
		}
	}
	return true
}

func (j *jobRuntime) resetAttemptTracking() {
	j.lastSampleProcessed = 0
	j.lastSampleAt = time.Time{}
	j.acks = map[string]checkpoint.TaskAck{}
	j.taskStatus = map[string]string{}
	j.taskErr = map[string]string{}
	j.taskMetrics = map[string]*runtime.TaskSnapshot{}
	j.exhausted = map[string]bool{}
	j.allExhausted = false
	j.finalCommitted = false
}

func (j *jobRuntime) activeCheckpointID() uint64 {
	if j.active == nil {
		return 0
	}
	return j.active.id
}

func (j *jobRuntime) placementsByWorker() map[string][]string {
	out := map[string][]string{}
	for tid, wid := range j.placements {
		out[wid] = append(out[wid], tid)
	}
	return out
}
