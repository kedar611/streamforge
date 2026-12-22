package source

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/streamforge/streamforge/internal/core"
)

// ParseError describes why a source line was rejected.
type ParseError struct {
	Reason string
	Detail string
}

func (e *ParseError) Error() string { return e.Reason + ": " + e.Detail }

type rawLine struct {
	EventTimeMs *int64          `json:"event_time_ms"`
	Key         string          `json:"key"`
	Payload     json.RawMessage `json:"payload"`
}

// ParseLine validates and converts a JSONL record into a canonical Event.
// Invalid records return a ParseError and are never silently modified.
func ParseLine(sourceID string, partition int32, lineStart int64, line []byte, requiredFields []string, maxRecordBytes int) (*core.Event, *ParseError) {
	trimmed := bytes.TrimRight(line, "\r\n")
	if maxRecordBytes > 0 && len(trimmed) > maxRecordBytes {
		return nil, &ParseError{Reason: "record_too_large", Detail: fmt.Sprintf("line is %d bytes; limit is %d", len(trimmed), maxRecordBytes)}
	}
	eventID := fmt.Sprintf("%s:%d:%d", sourceID, partition, lineStart)
	var raw rawLine
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, &ParseError{Reason: "malformed_json", Detail: err.Error()}
	}
	if raw.EventTimeMs == nil {
		return nil, &ParseError{Reason: "missing_event_time", Detail: "event_time_ms is required"}
	}
	if *raw.EventTimeMs <= 0 {
		return nil, &ParseError{Reason: "invalid_event_time", Detail: "event_time_ms must be a positive epoch millisecond value"}
	}
	if len(raw.Payload) == 0 {
		return nil, &ParseError{Reason: "missing_payload", Detail: "payload is required"}
	}
	payloadMap, err := core.DecodePayload(raw.Payload)
	if err != nil {
		return nil, &ParseError{Reason: "invalid_payload", Detail: err.Error()}
	}
	for _, f := range requiredFields {
		v, ok := payloadMap[f]
		if !ok || v == nil {
			return nil, &ParseError{Reason: "missing_required_field", Detail: fmt.Sprintf("payload.%s is required", f)}
		}
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw.Payload); err != nil {
		return nil, &ParseError{Reason: "invalid_payload", Detail: err.Error()}
	}
	return &core.Event{
		ID:          eventID,
		Key:         raw.Key,
		EventTimeMs: *raw.EventTimeMs,
		Payload:     compact.Bytes(),
		Source:      sourceID,
		Partition:   partition,
		Offset:      lineStart,
	}, nil
}

// RejectEvent builds the dead-letter record for a rejected input line.
func RejectEvent(jobID, sourceID string, partition int32, lineStart int64, line []byte, pe *ParseError) *core.Event {
	preview := line
	if len(preview) > 160 {
		preview = preview[:160]
	}
	payload := map[string]any{
		"event_id":    fmt.Sprintf("%s:%d:%d", sourceID, partition, lineStart),
		"reason":      pe.Reason,
		"detail":      pe.Detail,
		"job_id":      jobID,
		"source":      sourceID,
		"partition":   partition,
		"offset":      lineStart,
		"line_bytes":  len(line),
		"raw_preview": string(preview),
	}
	b, err := json.Marshal(payload)
	if err != nil {
		b = []byte(`{"reason":"reject_marshal_failed"}`)
	}
	return &core.Event{
		ID:          fmt.Sprintf("reject/%s/%d/%d", sourceID, partition, lineStart),
		EventTimeMs: 0,
		Payload:     b,
		Source:      "reject",
		Partition:   partition,
		Offset:      lineStart,
	}
}
