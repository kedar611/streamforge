package checkpoint

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/streamforge/streamforge/internal/state"
)

func TestValidateAcksAndManifestChain(t *testing.T) {
	dir := t.TempDir()
	store := NewStore(dir)
	abs := store.TaskStatePath("job", 1, 1, "task-a")
	art, err := state.WriteFileAtomic(abs, []byte(`{"meta":{},"entries":[]}`))
	if err != nil {
		t.Fatalf("write artifact: %v", err)
	}
	expected := map[string]string{"task-a": "source"}
	acks := map[string]TaskAck{
		"task-a": {
			JobID: "job", Attempt: 1, CheckpointID: 1, TaskID: "task-a", TaskKind: "source",
			StateArtifact: &ArtifactInfo{Path: store.TaskStateRel("job", 1, 1, "task-a"), Size: art.Size, SHA256: art.SHA256},
			SourceOffsets: []SourceOffsetState{{TaskID: "task-a", Partition: 0, NextOffset: 10}},
		},
	}
	m, err := ValidateAcks(store, "job", "hash1", 1, 1, 0, expected, acks, time.Now())
	if err != nil {
		t.Fatalf("valid acks rejected: %v", err)
	}
	// Missing ack rejected.
	if _, err := ValidateAcks(store, "job", "hash1", 1, 1, 0, map[string]string{"task-a": "source", "task-b": "sink"}, acks, time.Now()); err == nil {
		t.Fatalf("missing ack should be rejected")
	}
	// Corrupted digest rejected.
	bad := acks["task-a"]
	badArt := *bad.StateArtifact
	badArt.SHA256 = "deadbeef"
	bad.StateArtifact = &badArt
	if _, err := ValidateAcks(store, "job", "hash1", 1, 1, 0, expected, map[string]TaskAck{"task-a": bad}, time.Now()); err == nil {
		t.Fatalf("digest mismatch should be rejected")
	}
	// Duplicate ack is handled by coordinator map; here test wrong attempt.
	bad2 := acks["task-a"]
	bad2.Attempt = 9
	if _, err := ValidateAcks(store, "job", "hash1", 1, 1, 0, expected, map[string]TaskAck{"task-a": bad2}, time.Now()); err == nil {
		t.Fatalf("attempt mismatch should be rejected")
	}
	if _, err := store.WriteManifest(m); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	// Chain validation: parent link must match.
	m2 := *m
	m2.CheckpointID = 2
	m2.ParentCheckpointID = 0 // wrong parent
	if err := ValidateChain([]*Manifest{m, &m2}, "job", "hash1"); err == nil {
		t.Fatalf("broken parent chain should be rejected")
	}
	m2.ParentCheckpointID = 1
	if err := ValidateChain([]*Manifest{m, &m2}, "job", "hash1"); err != nil {
		t.Fatalf("valid chain rejected: %v", err)
	}
	if err := ValidateChain([]*Manifest{m, &m2}, "job", "different-hash"); err == nil {
		t.Fatalf("graph hash mismatch should be rejected")
	}
}

func TestCleanupUncommittedKeepsCommittedArtifacts(t *testing.T) {
	dir := t.TempDir()
	store := NewStore(dir)
	write := func(rel string) {
		p := store.Resolve(rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	committed := store.TaskStateRel("job", 1, 1, "t")
	uncommitted := store.TaskStateRel("job", 1, 2, "t")
	staging := store.SinkStagingRel("job", 1, "s")
	current := store.TaskStateRel("job", 3, 3, "t")
	write(committed)
	write(uncommitted)
	write(staging)
	write(current)
	m := &Manifest{Version: 1, JobID: "job", GraphHash: "h", CheckpointID: 1, AttemptID: 1,
		Participants: []Participant{{TaskID: "t", TaskKind: "source", StateArtifact: ArtifactInfo{Path: committed, Size: 1, SHA256: "x"}}}}
	if _, err := store.WriteManifest(m); err != nil {
		t.Fatal(err)
	}
	removed, err := store.CleanupUncommitted("job", 3)
	if err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if _, err := os.Stat(store.Resolve(committed)); err != nil {
		t.Fatalf("committed artifact was deleted")
	}
	if _, err := os.Stat(store.Resolve(current)); err != nil {
		t.Fatalf("current attempt artifact was deleted")
	}
	for _, rel := range []string{uncommitted, staging} {
		if _, err := os.Stat(store.Resolve(rel)); !os.IsNotExist(err) {
			t.Fatalf("uncommitted artifact %s should have been removed", rel)
		}
	}
	if len(removed) == 0 {
		t.Fatalf("expected removed paths reported")
	}
}
