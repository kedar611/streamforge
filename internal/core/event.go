// Package core contains the shared event, wire, operator and partitioning model
// for StreamForge (Blueprint Page 06 and Page 08).
package core

import (
	"encoding/json"
	"math"
)

const (
	// TerminalWatermark is the special watermark value emitted after the last event
	// of a finite input. It fires every remaining event-time timer.
	TerminalWatermark int64 = math.MaxInt64
	// NoWatermark is the initial watermark value before any input produced progress.
	NoWatermark int64 = math.MinInt64
)

// Kind identifies the type of an ordered envelope travelling on a channel.
type Kind int32

const (
	KindData Kind = iota
	KindWatermark
	KindBarrier
	KindEnd
)

func (k Kind) String() string {
	switch k {
	case KindData:
		return "DATA"
	case KindWatermark:
		return "WATERMARK"
	case KindBarrier:
		return "BARRIER"
	case KindEnd:
		return "END"
	default:
		return "UNKNOWN"
	}
}

// Event is the canonical record flowing through operators.
type Event struct {
	ID          string `json:"id"`                      // stable ID (source:partition:offset or derived)
	Key         string `json:"key,omitempty"`           // stable partitioning key assigned by keyBy
	EventTimeMs int64  `json:"event_time_ms"`           // UTC event time in milliseconds
	Payload     []byte `json:"payload"`                 // JSON payload
	Source      string `json:"source,omitempty"`        // logical source id
	Partition   int32  `json:"partition,omitempty"`     // source partition index
	Offset      int64  `json:"offset,omitempty"`        // line start byte offset in the partition file
}

// Envelope is the ordered wire message carried on every logical channel.
// DATA, WATERMARK, BARRIER and END all travel in-order on the same channel.
type Envelope struct {
	Attempt    uint64 `json:"attempt"`               // fenced job generation
	ChannelID  string `json:"channel_id"`            // logical channel identity
	Sequence   uint64 `json:"sequence"`              // strictly increasing FIFO sequence within attempt
	Kind       Kind   `json:"kind"`                  // DATA, WATERMARK, BARRIER, END
	Data       *Event `json:"data,omitempty"`        // for KindData
	Watermark  int64  `json:"watermark,omitempty"`   // for KindWatermark
	Checkpoint uint64 `json:"checkpoint,omitempty"`  // for KindBarrier
}

func DataEnvelope(attempt uint64, channelID string, seq uint64, ev *Event) Envelope {
	return Envelope{Attempt: attempt, ChannelID: channelID, Sequence: seq, Kind: KindData, Data: ev}
}

func WatermarkEnvelope(attempt uint64, channelID string, seq uint64, wm int64) Envelope {
	return Envelope{Attempt: attempt, ChannelID: channelID, Sequence: seq, Kind: KindWatermark, Watermark: wm}
}

func BarrierEnvelope(attempt uint64, channelID string, seq uint64, checkpoint uint64) Envelope {
	return Envelope{Attempt: attempt, ChannelID: channelID, Sequence: seq, Kind: KindBarrier, Checkpoint: checkpoint}
}

func EndEnvelope(attempt uint64, channelID string, seq uint64) Envelope {
	return Envelope{Attempt: attempt, ChannelID: channelID, Sequence: seq, Kind: KindEnd}
}

// EnvelopeSize returns an approximate encoded size in bytes used for channel byte caps.
func EnvelopeSize(env Envelope) int64 {
	size := int64(96) + int64(len(env.ChannelID))
	if env.Data != nil {
		size += int64(len(env.Data.ID) + len(env.Data.Key) + len(env.Data.Payload) + len(env.Data.Source)) + 64
	}
	return size
}

// OutputRecord is the committed output row format written by checkpoint-file sinks.
type OutputRecord struct {
	ID          string          `json:"id"`
	Key         string          `json:"key,omitempty"`
	EventTimeMs int64           `json:"event_time_ms"`
	Payload     json.RawMessage `json:"payload"`
}

// RecordFromEvent converts an event emitted by an operator into a committed output row.
func RecordFromEvent(ev *Event) OutputRecord {
	payload := json.RawMessage(ev.Payload)
	if len(payload) == 0 {
		payload = json.RawMessage("{}")
	}
	return OutputRecord{ID: ev.ID, Key: ev.Key, EventTimeMs: ev.EventTimeMs, Payload: payload}
}
