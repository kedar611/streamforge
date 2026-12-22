package graph

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
)

// Normalize returns a copy of the spec with defaults applied and implicit inputs resolved.
func (s *JobSpec) Normalize() *JobSpec {
	cp := *s
	cp.Sources = append([]SourceSpec(nil), s.Sources...)
	cp.Operators = append([]OperatorSpec(nil), s.Operators...)
	for i := range cp.Operators {
		cp.Operators[i].Inputs = append([]string(nil), cp.Operators[i].Inputs...)
	}
	if cp.Source != nil {
		cp.Sources = append([]SourceSpec{*cp.Source}, cp.Sources...)
		cp.Source = nil
	}
	if cp.Parallelism <= 0 {
		cp.Parallelism = 1
	}
	for i := range cp.Sources {
		src := &cp.Sources[i]
		if src.Prefix == "" {
			src.Prefix = src.ID
		}
		if src.Partitions <= 0 {
			src.Partitions = 1
		}
		if src.WatermarkIntervalMs <= 0 {
			src.WatermarkIntervalMs = 1000
		}
		if src.MaxRecordBytes <= 0 {
			src.MaxRecordBytes = 1 << 20
		}
		if src.OutOfOrderMs < 0 {
			src.OutOfOrderMs = 0
		}
	}
	// Resolve implicit chaining: an operator without an explicit input follows the
	// previous operator (or the single source when it is the first operator).
	prev := ""
	if len(cp.Sources) == 1 {
		prev = cp.Sources[0].ID
	}
	for i := range cp.Operators {
		op := &cp.Operators[i]
		if op.Type == "join" && len(op.Inputs) == 0 && op.Input != "" {
			op.Inputs = []string{op.Input}
			op.Input = ""
		}
		if op.Type != "join" && op.Input == "" && len(op.Inputs) == 0 && prev != "" {
			op.Input = prev
		}
		if op.Type == "tumbling" && op.ValueField == "" {
			op.ValueField = "amount_paise"
		}
		if (op.Type == "tumbling" || op.Type == "join") && op.MaxBufferRecords <= 0 {
			op.MaxBufferRecords = 1_000_000
		}
		prev = op.ID
	}
	if cp.Sink.Input == "" {
		cp.Sink.Input = prev
	}
	if cp.Sink.Type == "" {
		cp.Sink.Type = "checkpoint_file"
	}
	if cp.Sink.Path == "" {
		cp.Sink.Path = "results"
	}
	if cp.Checkpoint.IntervalMs <= 0 {
		cp.Checkpoint.IntervalMs = 5000
	}
	if cp.Checkpoint.TimeoutMs <= 0 {
		cp.Checkpoint.TimeoutMs = 30000
	}
	if cp.Limits.MaxQueueRecords <= 0 {
		cp.Limits.MaxQueueRecords = 256
	}
	if cp.Limits.MaxQueueBytes <= 0 {
		cp.Limits.MaxQueueBytes = 4 << 20
	}
	if cp.Limits.RemoteWindow <= 0 {
		cp.Limits.RemoteWindow = 64
	}
	if cp.Limits.MaxAttempts <= 0 {
		cp.Limits.MaxAttempts = 10
	}
	return &cp
}

// GraphHash returns the SHA-256 fingerprint of the normalized job definition.
func GraphHash(spec *JobSpec) (string, error) {
	norm := spec.Normalize()
	b, err := json.Marshal(norm)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func isValidID(id string) bool {
	if id == "" {
		return false
	}
	for i, r := range id {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-'
		if !ok {
			return false
		}
		if i == 0 && (r == '-' || r == '_') {
			return false
		}
	}
	return !strings.HasPrefix(id, "__")
}
