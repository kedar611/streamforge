package localrun

import (
	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
)

func buildLocalTasks(plan *graph.Plan, dataDir string) []*pb.TaskSpec {
	specs := make([]*pb.TaskSpec, 0, len(plan.Tasks))
	for _, t := range plan.Tasks {
		s := &pb.TaskSpec{
			JobId: plan.JobID, Attempt: localAttempt, GraphHash: plan.GraphHash, TaskId: t.ID,
			NodeId: t.NodeID, TaskKind: t.Kind, Index: int32(t.Index), Parallelism: int32(t.Parallelism),
			OperatorType: t.OperatorType, OperatorConfigJson: string(t.Config), DataDir: dataDir, SideKind: t.SideKind,
		}
		for _, in := range t.Inputs {
			s.Inputs = append(s.Inputs, &pb.InputSpec{ChannelId: in.ChannelID, FromTask: in.FromTask, Port: int32(in.Port)})
		}
		for _, out := range t.Outputs {
			s.Outputs = append(s.Outputs, &pb.OutputSpec{
				ChannelId: out.ChannelID, ToTask: out.ToTask, ToIndex: int32(out.ToIndex), ToParallelism: int32(out.ToParallelism),
				Mode: out.Mode, KeyField: out.KeyField, Stream: out.Stream,
			})
		}
		specs = append(specs, s)
	}
	return specs
}

func convertAck(p *pb.CheckpointAck) checkpoint.TaskAck {
	a := checkpoint.TaskAck{
		JobID: p.JobId, Attempt: p.Attempt, CheckpointID: p.CheckpointId, TaskID: p.TaskId,
		TaskKind: p.TaskKind, Error: p.Error, AlignMs: p.AlignMs, SnapshotMs: p.SnapshotMs,
	}
	if p.StateArtifact != nil {
		a.StateArtifact = &checkpoint.ArtifactInfo{Path: p.StateArtifact.Path, Size: p.StateArtifact.Size, SHA256: p.StateArtifact.Sha256}
	}
	for _, c := range p.SinkChunks {
		a.SinkChunks = append(a.SinkChunks, checkpoint.ChunkInfo{
			TaskID: c.TaskId, Kind: c.Kind, Path: c.Path, Records: c.Records, Bytes: c.Bytes, SHA256: c.Sha256,
		})
	}
	for _, o := range p.SourceOffsets {
		a.SourceOffsets = append(a.SourceOffsets, checkpoint.SourceOffsetState{
			TaskID: o.TaskId, Partition: o.Partition, NextOffset: o.NextOffset,
			MaxEventTimeMs: o.MaxEventTimeMs, Watermark: o.Watermark, Finished: o.Finished,
		})
	}
	return a
}
