// Package localrun executes a whole job in-process using the same runtime, operators and
// checkpoint commit protocol as the distributed deployment (Blueprint Page 07 acceptance).
package localrun

import (
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/runtime"
)

const localAttempt uint64 = 1

// Result summarizes a completed local job run.
type Result struct {
	JobID            string                  `json:"job_id"`
	GraphHash        string                  `json:"graph_hash"`
	FinalCheckpoint  uint64                  `json:"final_checkpoint"`
	Manifests        []*checkpoint.Manifest  `json:"-"`
	RecordsCommitted int64                   `json:"records_committed"`
	SideRecords      int64                   `json:"side_records"`
	Checkpoints      int                     `json:"checkpoints"`
	ElapsedMs        int64                   `json:"elapsed_ms"`
}

type statusEvent struct {
	taskID string
	status string
	errMsg string
}

type driver struct {
	ackCh    chan *pb.CheckpointAck
	statusCh chan statusEvent
}

func (d *driver) AckCheckpoint(ack *pb.CheckpointAck) { d.ackCh <- ack }

func (d *driver) ReportStatus(jobID string, attempt uint64, taskID, status, errMsg string) {
	d.statusCh <- statusEvent{taskID: taskID, status: status, errMsg: errMsg}
}

type cpState struct {
	id      uint64
	final   bool
	started time.Time
}

type runState struct {
	store        *checkpoint.Store
	plan         *graph.Plan
	expected     map[string]string
	sourceTasks  []string
	acks         map[string]checkpoint.TaskAck
	statuses     map[string]string
	exhausted    map[string]bool
	inFlight     *cpState
	lastCommit   uint64
	nextCP       uint64
	manifests    []*checkpoint.Manifest
	finalCommit  bool
	allExhausted bool
	lastCkptAt   time.Time
}

func (s *runState) allDone() bool {
	for id := range s.expected {
		if s.statuses[id] != runtime.StatusDone {
			return false
		}
	}
	return true
}

func (s *runState) result(jobID, hash string, start time.Time) *Result {
	res := &Result{
		JobID: jobID, GraphHash: hash, FinalCheckpoint: s.lastCommit,
		Manifests: s.manifests, Checkpoints: len(s.manifests), ElapsedMs: time.Since(start).Milliseconds(),
	}
	for _, m := range s.manifests {
		for _, ch := range m.SinkChunks {
			if ch.Kind == "main" || ch.Kind == "" {
				res.RecordsCommitted += ch.Records
			} else {
				res.SideRecords += ch.Records
			}
		}
	}
	return res
}
