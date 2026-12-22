package transport

import (
	streamforgev1 "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/core"
)

// KindToPB converts a core envelope kind to protobuf.
func KindToPB(k core.Kind) streamforgev1.EnvelopeKind {
	switch k {
	case core.KindData:
		return streamforgev1.EnvelopeKind_ENVELOPE_KIND_DATA
	case core.KindWatermark:
		return streamforgev1.EnvelopeKind_ENVELOPE_KIND_WATERMARK
	case core.KindBarrier:
		return streamforgev1.EnvelopeKind_ENVELOPE_KIND_BARRIER
	case core.KindEnd:
		return streamforgev1.EnvelopeKind_ENVELOPE_KIND_END
	default:
		return streamforgev1.EnvelopeKind_ENVELOPE_KIND_UNSPECIFIED
	}
}

// KindFromPB converts a protobuf envelope kind to core.
func KindFromPB(k streamforgev1.EnvelopeKind) core.Kind {
	switch k {
	case streamforgev1.EnvelopeKind_ENVELOPE_KIND_DATA:
		return core.KindData
	case streamforgev1.EnvelopeKind_ENVELOPE_KIND_WATERMARK:
		return core.KindWatermark
	case streamforgev1.EnvelopeKind_ENVELOPE_KIND_BARRIER:
		return core.KindBarrier
	case streamforgev1.EnvelopeKind_ENVELOPE_KIND_END:
		return core.KindEnd
	default:
		return core.KindData
	}
}

// EnvelopeToPB converts a core envelope to its wire representation.
func EnvelopeToPB(env core.Envelope) *streamforgev1.Envelope {
	out := &streamforgev1.Envelope{
		Attempt:    env.Attempt,
		ChannelId:  env.ChannelID,
		Sequence:   env.Sequence,
		Kind:       KindToPB(env.Kind),
		Watermark:  env.Watermark,
		Checkpoint: env.Checkpoint,
	}
	if env.Data != nil {
		out.Data = &streamforgev1.Event{
			Id:          env.Data.ID,
			Key:         env.Data.Key,
			EventTimeMs: env.Data.EventTimeMs,
			Payload:     env.Data.Payload,
			Source:      env.Data.Source,
			Partition:   env.Data.Partition,
			Offset:      env.Data.Offset,
		}
	}
	return out
}

// PBToEnvelope converts a wire envelope to core.
func PBToEnvelope(env *streamforgev1.Envelope) core.Envelope {
	if env == nil {
		return core.Envelope{}
	}
	out := core.Envelope{
		Attempt:    env.Attempt,
		ChannelID:  env.ChannelId,
		Sequence:   env.Sequence,
		Kind:       KindFromPB(env.Kind),
		Watermark:  env.Watermark,
		Checkpoint: env.Checkpoint,
	}
	if env.Data != nil {
		out.Data = &core.Event{
			ID:          env.Data.Id,
			Key:         env.Data.Key,
			EventTimeMs: env.Data.EventTimeMs,
			Payload:     append([]byte(nil), env.Data.Payload...),
			Source:      env.Data.Source,
			Partition:   env.Data.Partition,
			Offset:      env.Data.Offset,
		}
	}
	return out
}
