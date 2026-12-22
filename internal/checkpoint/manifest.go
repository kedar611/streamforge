// Package checkpoint implements aligned barrier manifests, atomic commit publication and
// safe orphan cleanup (Blueprint Pages 16 and 17).
package checkpoint

import "time"

// ManifestVersion is the committed manifest schema version.
const ManifestVersion = 1

// ArtifactInfo describes an immutable snapshot artifact (path relative to the data dir).
type ArtifactInfo struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// ChunkInfo describes a prepared sink output chunk.
type ChunkInfo struct {
	TaskID  string `json:"task_id"`
	Kind    string `json:"kind"` // main | late | reject
	Path    string `json:"path"` // relative to data dir
	Records int64  `json:"records"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
}

// SourceOffsetState is the replay state of one source partition.
type SourceOffsetState struct {
	TaskID         string `json:"task_id"`
	Partition      int32  `json:"partition"`
	NextOffset     int64  `json:"next_offset"`
	MaxEventTimeMs int64  `json:"max_event_time_ms"`
	Watermark      int64  `json:"watermark"`
	Finished       bool   `json:"finished"`
}

// TaskAck is sent by every source, operator and sink task at a checkpoint barrier.
type TaskAck struct {
	JobID         string
	Attempt       uint64
	CheckpointID  uint64
	TaskID        string
	TaskKind      string
	Error         string
	StateArtifact *ArtifactInfo
	SinkChunks    []ChunkInfo
	SourceOffsets []SourceOffsetState
	AlignMs       int64
	SnapshotMs    int64
}

// Participant identifies an expected checkpoint participant.
type Participant struct {
	TaskID        string       `json:"task_id"`
	TaskKind      string       `json:"task_kind"`
	StateArtifact ArtifactInfo `json:"state_artifact"`
}

// Manifest is the single durable publication boundary for committed output.
type Manifest struct {
	Version              int                 `json:"version"`
	JobID                string              `json:"job_id"`
	GraphHash            string              `json:"graph_hash"`
	CheckpointID         uint64              `json:"checkpoint_id"`
	AttemptID            uint64              `json:"attempt_id"`
	ParentCheckpointID   uint64              `json:"parent_checkpoint_id"`
	CreatedAt            time.Time           `json:"created_at"`
	Participants         []Participant       `json:"participants"`
	SourceOffsets        []SourceOffsetState `json:"source_offsets"`
	SinkChunks           []ChunkInfo         `json:"sink_chunks"`
}

// RecordsCommitted returns the number of main-stream records committed by this manifest.
func (m *Manifest) RecordsCommitted() int64 {
	var n int64
	for _, c := range m.SinkChunks {
		n += c.Records
	}
	return n
}

// MainRecordsCommitted returns main-stream records only.
func (m *Manifest) MainRecordsCommitted() int64 {
	var n int64
	for _, c := range m.SinkChunks {
		if c.Kind == "" || c.Kind == "main" {
			n += c.Records
		}
	}
	return n
}

// SnapshotBytes is the total durable state size referenced by the manifest.
func (m *Manifest) SnapshotBytes() int64 {
	var n int64
	for _, p := range m.Participants {
		n += p.StateArtifact.Size
	}
	return n
}
