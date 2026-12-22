// Package graph implements DAG definitions, validation, and logical-to-physical planning
// (Blueprint Pages 07 and 09).
package graph

import (
	"bytes"
	"fmt"
	"io"

	"gopkg.in/yaml.v3"
)

// SourceSpec configures a replayable partitioned JSONL source.
type SourceSpec struct {
	ID                  string   `yaml:"id" json:"id"`
	Type                string   `yaml:"type" json:"type"`
	Path                string   `yaml:"path" json:"path"` // directory containing <prefix>-<n>.jsonl
	Prefix              string   `yaml:"prefix,omitempty" json:"prefix,omitempty"`
	Partitions          int      `yaml:"partitions,omitempty" json:"partitions,omitempty"`
	OutOfOrderMs        int64    `yaml:"out_of_order_ms,omitempty" json:"out_of_order_ms,omitempty"`
	WatermarkIntervalMs int64    `yaml:"watermark_interval_ms,omitempty" json:"watermark_interval_ms,omitempty"`
	Follow              bool     `yaml:"follow,omitempty" json:"follow,omitempty"`
	RequiredFields      []string `yaml:"required_fields,omitempty" json:"required_fields,omitempty"`
	MaxRecordBytes      int      `yaml:"max_record_bytes,omitempty" json:"max_record_bytes,omitempty"`
}

// OperatorSpec configures a logical operator. KeyBy is fused into edge routing.
type OperatorSpec struct {
	ID                string   `yaml:"id" json:"id"`
	Type              string   `yaml:"type" json:"type"` // filter | map | keyBy | tumbling | join
	Input             string   `yaml:"input,omitempty" json:"input,omitempty"`
	Inputs            []string `yaml:"inputs,omitempty" json:"inputs,omitempty"`
	Fn                string   `yaml:"fn,omitempty" json:"fn,omitempty"`
	Field             string   `yaml:"field,omitempty" json:"field,omitempty"`
	SizeMs            int64    `yaml:"size_ms,omitempty" json:"size_ms,omitempty"`
	AllowedLatenessMs int64    `yaml:"allowed_lateness_ms,omitempty" json:"allowed_lateness_ms,omitempty"`
	ValueField        string   `yaml:"value_field,omitempty" json:"value_field,omitempty"`
	IntervalMs        int64    `yaml:"interval_ms,omitempty" json:"interval_ms,omitempty"`
	GraceMs           int64    `yaml:"grace_ms,omitempty" json:"grace_ms,omitempty"`
	MaxBufferRecords  int64    `yaml:"max_buffer_records,omitempty" json:"max_buffer_records,omitempty"`
}

// SinkSpec configures the checkpoint-committed file sink.
type SinkSpec struct {
	Type              string `yaml:"type" json:"type"`
	Path              string `yaml:"path,omitempty" json:"path,omitempty"`
	Input             string `yaml:"input,omitempty" json:"input,omitempty"`
	SlowRecordDelayMs int    `yaml:"slow_record_delay_ms,omitempty" json:"slow_record_delay_ms,omitempty"`
}

// CheckpointSpec configures checkpoint interval and timeout.
type CheckpointSpec struct {
	IntervalMs int64 `yaml:"interval_ms" json:"interval_ms"`
	TimeoutMs  int64 `yaml:"timeout_ms" json:"timeout_ms"`
}

// LimitsSpec configures bounded queues and recovery limits.
type LimitsSpec struct {
	MaxQueueRecords int   `yaml:"max_queue_records,omitempty" json:"max_queue_records,omitempty"`
	MaxQueueBytes   int64 `yaml:"max_queue_bytes,omitempty" json:"max_queue_bytes,omitempty"`
	RemoteWindow    int   `yaml:"remote_window,omitempty" json:"remote_window,omitempty"`
	MaxAttempts     int   `yaml:"max_attempts,omitempty" json:"max_attempts,omitempty"`
}

// JobSpec is the full user-facing job definition.
type JobSpec struct {
	Job         string         `yaml:"job" json:"job"`
	Parallelism int            `yaml:"parallelism" json:"parallelism"`
	Source      *SourceSpec    `yaml:"source,omitempty" json:"source,omitempty"`
	Sources     []SourceSpec   `yaml:"sources,omitempty" json:"sources,omitempty"`
	Operators   []OperatorSpec `yaml:"operators" json:"operators"`
	Sink        SinkSpec       `yaml:"sink" json:"sink"`
	Checkpoint  CheckpointSpec `yaml:"checkpoint" json:"checkpoint"`
	Limits      LimitsSpec     `yaml:"limits,omitempty" json:"limits,omitempty"`
}

// Parse decodes a YAML or JSON job specification, rejecting unknown fields.
func Parse(data []byte) (*JobSpec, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var spec JobSpec
	if err := dec.Decode(&spec); err != nil {
		return nil, fmt.Errorf("parse job spec: %w", err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("expected one job document")
	}
	return &spec, nil
}

// MarshalYAML renders a normalized spec as YAML.
func MarshalYAML(spec *JobSpec) ([]byte, error) {
	return yaml.Marshal(spec)
}
