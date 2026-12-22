// Package runtime implements the task execution engine: one goroutine per task owns state
// and timers, tasks communicate over bounded FIFO channels, and aligned barriers trigger
// synchronous snapshots (Blueprint Pages 08, 14, 16).
package runtime

import pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"

// Task lifecycle statuses.
const (
	StatusPrepared = "PREPARED"
	StatusRunning  = "RUNNING"
	StatusDone     = "DONE"
	StatusFailed   = "FAILED"
	StatusStopped  = "STOPPED"
)

// ChannelMetrics exposes per-input queue occupancy for backpressure observability.
type ChannelMetrics struct {
	ChannelID    string `json:"channel_id"`
	FromTask     string `json:"from_task"`
	Port         int    `json:"port"`
	Records      int    `json:"records"`
	Bytes        int64  `json:"bytes"`
	PeakRecords  int    `json:"peak_records"`
	PeakBytes    int64  `json:"peak_bytes"`
	BlockedSends int64  `json:"blocked_sends"`
	Sends        int64  `json:"sends"`
	Receives     int64  `json:"receives"`
	Blocked      bool   `json:"blocked"`
	BarrierSeen  bool   `json:"barrier_seen"`
	Finished     bool   `json:"finished"`
	PumpBuffered int    `json:"pump_buffered"`
}

// TaskSnapshot is the runtime metrics view of one task sent to the coordinator.
type TaskSnapshot struct {
	JobID                string           `json:"job_id"`
	Attempt              uint64           `json:"attempt"`
	TaskID               string           `json:"task_id"`
	TaskKind             string           `json:"task_kind"`
	OperatorType         string           `json:"operator_type"`
	Index                int              `json:"index"`
	Parallelism          int              `json:"parallelism"`
	Status               string           `json:"status"`
	Error                string           `json:"error,omitempty"`
	EventsIn             int64            `json:"events_in"`
	EventsOut            int64            `json:"events_out"`
	EventsProcessed      int64            `json:"events_processed"`
	EventsRead           int64            `json:"events_read"`
	Rejected             int64            `json:"rejected"`
	LateAccepted         int64            `json:"late_accepted"`
	LateRejected         int64            `json:"late_rejected"`
	LateEmitted          int64            `json:"late_emitted"`
	WindowsEmitted       int64            `json:"windows_emitted"`
	JoinsEmitted         int64            `json:"joins_emitted"`
	SideOut              int64            `json:"side_out"`
	RecordsWritten       int64            `json:"records_written"`
	Watermark            int64            `json:"watermark"`
	LastOutWatermark     int64            `json:"last_out_watermark"`
	StateBytes           int64            `json:"state_bytes"`
	StateEntries         int              `json:"state_entries"`
	PendingRecords       int64            `json:"pending_records,omitempty"`
	CheckpointsCompleted int64            `json:"checkpoints_completed"`
	LastCheckpoint       uint64           `json:"last_checkpoint"`
	Channels             []ChannelMetrics `json:"channels,omitempty"`
}

// Hooks connects an Executor to its control plane (worker gRPC client or local driver).
type Hooks interface {
	AckCheckpoint(ack *pb.CheckpointAck)
	ReportStatus(jobID string, attempt uint64, taskID, status, errMsg string)
}

// taskSnapshotMeta is stored in the Extra field of each task's snapshot artifact.
type taskSnapshotMeta struct {
	Operator        []byte           `json:"operator,omitempty"`
	InputWatermarks map[string]int64 `json:"input_watermarks,omitempty"`
	LastOutWM       int64            `json:"last_out_wm"`
	SideKind        string           `json:"side_kind,omitempty"`
}
