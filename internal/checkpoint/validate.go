package checkpoint

import (
	"fmt"
	"sort"
	"time"

	"github.com/streamforge/streamforge/internal/state"
)

func verifyArtifactFile(store *Store, rel string, size int64, sha string) error {
	if err := SafeRel(rel); err != nil {
		return err
	}
	abs := store.Resolve(rel)
	gotSize, gotSHA, err := state.FileSHA256(abs)
	if err != nil {
		return fmt.Errorf("artifact %s unreadable: %w", rel, err)
	}
	if size > 0 && gotSize != size {
		return fmt.Errorf("artifact %s size mismatch: got %d want %d", rel, gotSize, size)
	}
	if sha == "" {
		return fmt.Errorf("artifact %s missing sha256", rel)
	}
	if gotSHA != sha {
		return fmt.Errorf("artifact %s sha256 mismatch: got %s want %s", rel, gotSHA, sha)
	}
	return nil
}

// ValidateAcks verifies that every expected participant acknowledged with durable,
// digest-matching artifacts and builds the manifest to publish.
func ValidateAcks(
	store *Store,
	jobID, graphHash string,
	checkpointID, attempt, parent uint64,
	expected map[string]string, // taskID -> taskKind
	acks map[string]TaskAck,
	now time.Time,
) (*Manifest, error) {
	if len(acks) != len(expected) {
		return nil, fmt.Errorf("checkpoint %d: got %d acks, expected %d", checkpointID, len(acks), len(expected))
	}
	m := &Manifest{
		Version:            ManifestVersion,
		JobID:              jobID,
		GraphHash:          graphHash,
		CheckpointID:       checkpointID,
		AttemptID:          attempt,
		ParentCheckpointID: parent,
		CreatedAt:          now.UTC(),
	}
	taskIDs := make([]string, 0, len(expected))
	for id := range expected {
		taskIDs = append(taskIDs, id)
	}
	sort.Strings(taskIDs)
	for _, taskID := range taskIDs {
		kind := expected[taskID]
		ack, ok := acks[taskID]
		if !ok {
			return nil, fmt.Errorf("checkpoint %d: missing ack from %s", checkpointID, taskID)
		}
		if ack.JobID != jobID || ack.Attempt != attempt || ack.CheckpointID != checkpointID {
			return nil, fmt.Errorf("checkpoint %d: ack from %s has mismatched identity (job=%s attempt=%d cp=%d)",
				checkpointID, taskID, ack.JobID, ack.Attempt, ack.CheckpointID)
		}
		if ack.Error != "" {
			return nil, fmt.Errorf("checkpoint %d: task %s reported error: %s", checkpointID, taskID, ack.Error)
		}
		if ack.StateArtifact == nil {
			return nil, fmt.Errorf("checkpoint %d: task %s missing state artifact", checkpointID, taskID)
		}
		if err := verifyArtifactFile(store, ack.StateArtifact.Path, ack.StateArtifact.Size, ack.StateArtifact.SHA256); err != nil {
			return nil, fmt.Errorf("checkpoint %d task %s state: %w", checkpointID, taskID, err)
		}
		m.Participants = append(m.Participants, Participant{
			TaskID:        taskID,
			TaskKind:      kind,
			StateArtifact: *ack.StateArtifact,
		})
		for _, ch := range ack.SinkChunks {
			if ch.TaskID == "" {
				ch.TaskID = taskID
			}
			if ch.Kind == "" {
				ch.Kind = "main"
			}
			if ch.Records > 0 {
				if err := verifyArtifactFile(store, ch.Path, ch.Bytes, ch.SHA256); err != nil {
					return nil, fmt.Errorf("checkpoint %d task %s chunk: %w", checkpointID, taskID, err)
				}
				m.SinkChunks = append(m.SinkChunks, ch)
			}
		}
		m.SourceOffsets = append(m.SourceOffsets, ack.SourceOffsets...)
	}
	sort.Slice(m.SinkChunks, func(i, j int) bool {
		if m.SinkChunks[i].Kind != m.SinkChunks[j].Kind {
			return m.SinkChunks[i].Kind < m.SinkChunks[j].Kind
		}
		return m.SinkChunks[i].Path < m.SinkChunks[j].Path
	})
	return m, nil
}
