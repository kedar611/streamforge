// Package store persists coordinator metadata in SQLite: workers, jobs, attempts,
// task assignments, checkpoints, recovery events and metrics samples.
package store

import "time"

const (
	WorkerActive = "ACTIVE"
	WorkerDead   = "DEAD"

	StateCreated      = "CREATED"
	StateValidated    = "VALIDATED"
	StateDeploying    = "DEPLOYING"
	StateRunning      = "RUNNING"
	StateCheckpointing = "CHECKPOINTING"
	StateRecovering   = "RECOVERING"
	StateFinished     = "FINISHED"
	StateFailed       = "FAILED"
	StateCancelled    = "CANCELLED"
)

// Worker is a registered worker process.
type Worker struct {
	ID              string    `json:"id"`
	Address         string    `json:"address"`
	Slots           int       `json:"slots"`
	Status          string    `json:"status"`
	RegisteredAt    time.Time `json:"registered_at"`
	LastHeartbeatAt time.Time `json:"last_heartbeat_at"`
}

// Job is the persisted job record.
type Job struct {
	ID               string     `json:"id"`
	Name             string     `json:"name"`
	SpecJSON         string     `json:"-"`
	GraphHash        string     `json:"graph_hash"`
	State            string     `json:"state"`
	Attempt          uint64     `json:"attempt"`
	Parallelism      int        `json:"parallelism"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
	FinishedAt       *time.Time `json:"finished_at,omitempty"`
	Error            string     `json:"error,omitempty"`
	ActiveCheckpoint uint64     `json:"active_checkpoint"`
	Exhausted        bool       `json:"exhausted"`
}

// Attempt records one fenced execution attempt of a job.
type Attempt struct {
	JobID     string     `json:"job_id"`
	Attempt   uint64     `json:"attempt"`
	State     string     `json:"state"`
	Reason    string     `json:"reason,omitempty"`
	StartedAt *time.Time `json:"started_at,omitempty"`
	EndedAt   *time.Time `json:"ended_at,omitempty"`
}

// TaskAssignment maps a task instance to a worker for an attempt.
type TaskAssignment struct {
	JobID     string `json:"job_id"`
	Attempt   uint64 `json:"attempt"`
	TaskID    string `json:"task_id"`
	NodeID    string `json:"node_id"`
	TaskKind  string `json:"task_kind"`
	WorkerID  string `json:"worker_id"`
	TaskIndex int    `json:"task_index"`
}

// CheckpointRecord is the DB history row for a checkpoint.
type CheckpointRecord struct {
	JobID            string     `json:"job_id"`
	CheckpointID     uint64     `json:"checkpoint_id"`
	Attempt          uint64     `json:"attempt"`
	Status           string     `json:"status"`
	Trigger          string     `json:"trigger"`
	StartedAt        time.Time  `json:"started_at"`
	CompletedAt      *time.Time `json:"completed_at,omitempty"`
	DurationMs       int64      `json:"duration_ms"`
	AlignMs          int64      `json:"align_ms"`
	SnapshotMs       int64      `json:"snapshot_ms"`
	StateBytes       int64      `json:"state_bytes"`
	RecordsCommitted int64      `json:"records_committed"`
	ManifestPath     string     `json:"manifest_path,omitempty"`
	Error            string     `json:"error,omitempty"`
}

// RecoveryEvent records a failure/recovery transition.
type RecoveryEvent struct {
	ID                int64      `json:"id"`
	JobID             string     `json:"job_id"`
	FailedAttempt     uint64     `json:"failed_attempt"`
	NewAttempt        uint64     `json:"new_attempt"`
	Reason            string     `json:"reason"`
	RestoreCheckpoint uint64     `json:"restore_checkpoint"`
	StartedAt         time.Time  `json:"started_at"`
	CompletedAt       *time.Time `json:"completed_at,omitempty"`
	DurationMs        int64      `json:"duration_ms"`
}

// MetricsSample is one periodic job metrics sample for dashboards/benchmarks.
type MetricsSample struct {
	ID               int64     `json:"id"`
	JobID            string    `json:"job_id"`
	TS               time.Time `json:"ts"`
	EventsRead       int64     `json:"events_read"`
	EventsProcessed  int64     `json:"events_processed"`
	EventsOut        int64     `json:"events_out"`
	LateAccepted     int64     `json:"late_accepted"`
	LateRejected     int64     `json:"late_rejected"`
	Rejected         int64     `json:"rejected"`
	QueueRecords     int64     `json:"queue_records"`
	QueueBytes       int64     `json:"queue_bytes"`
	StateBytes       int64     `json:"state_bytes"`
	WatermarkMs      int64     `json:"watermark_ms"`
	CommittedRecords int64     `json:"committed_records"`
	Rate             float64   `json:"rate"`
}

// CommittedChunk indexes a chunk referenced by a committed manifest.
type CommittedChunk struct {
	JobID        string `json:"job_id"`
	CheckpointID uint64 `json:"checkpoint_id"`
	TaskID       string `json:"task_id"`
	Kind         string `json:"kind"`
	Path         string `json:"path"`
	Records      int64  `json:"records"`
	Bytes        int64  `json:"bytes"`
	SHA256       string `json:"sha256"`
}
