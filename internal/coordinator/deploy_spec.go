package coordinator

import (
	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
)

func buildTaskSpec(jobID string, attempt uint64, graphHash string, t *graph.PlanTask, placements, addrs map[string]string, dataDir string, manifest *checkpoint.Manifest) *pb.TaskSpec {
	spec := &pb.TaskSpec{
		JobId: jobID, Attempt: attempt, GraphHash: graphHash, TaskId: t.ID, NodeId: t.NodeID,
		TaskKind: t.Kind, Index: int32(t.Index), Parallelism: int32(t.Parallelism),
		OperatorType: t.OperatorType, OperatorConfigJson: string(t.Config), DataDir: dataDir, SideKind: t.SideKind,
	}
	for _, in := range t.Inputs {
		spec.Inputs = append(spec.Inputs, &pb.InputSpec{ChannelId: in.ChannelID, FromTask: in.FromTask, Port: int32(in.Port)})
	}
	for _, out := range t.Outputs {
		tw := placements[out.ToTask]
		spec.Outputs = append(spec.Outputs, &pb.OutputSpec{
			ChannelId: out.ChannelID, ToTask: out.ToTask, ToIndex: int32(out.ToIndex), ToParallelism: int32(out.ToParallelism),
			Mode: out.Mode, KeyField: out.KeyField, Stream: out.Stream, ToWorker: tw, Address: addrs[tw],
		})
	}
	if manifest != nil {
		for _, p := range manifest.Participants {
			if p.TaskID == t.ID {
				spec.RestoreState = &pb.RestoreArtifact{Path: p.StateArtifact.Path, Size: p.StateArtifact.Size, Sha256: p.StateArtifact.SHA256}
				break
			}
		}
	}
	return spec
}

func uniqueWorkers(placements map[string]string) map[string]bool {
	out := map[string]bool{}
	for _, w := range placements {
		out[w] = true
	}
	return out
}

func copyStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sortStrings(keys)
	return keys
}

func sortStrings(in []string) {
	for i := 1; i < len(in); i++ {
		for j := i; j > 0 && in[j] < in[j-1]; j-- {
			in[j], in[j-1] = in[j-1], in[j]
		}
	}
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

func artifactInfoPB(a checkpoint.ArtifactInfo) *pb.Artifact {
	return &pb.Artifact{Path: a.Path, Size: a.Size, Sha256: a.SHA256}
}
