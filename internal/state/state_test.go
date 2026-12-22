package state

import (
	"context"
	"path/filepath"
	"testing"
)

func TestMemoryBackendSnapshotRoundTrip(t *testing.T) {
	dir := t.TempDir()
	b := NewMemoryBackend()
	if err := b.Put("ns", "k2", []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := b.Put("ns", "k1", []byte("one")); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	meta := SnapshotMeta{JobID: "job", GraphHash: "hash", TaskID: "task", Attempt: 1, CheckpointID: 7, Extra: []byte(`{"x":1}`), Path: filepath.Join(dir, "snap.json")}
	art, err := b.Snapshot(ctx, meta)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if art.Size == 0 || art.SHA256 == "" || art.Records != 2 {
		t.Fatalf("unexpected artifact: %+v", art)
	}
	restored := NewMemoryBackend()
	if err := restored.Restore(ctx, art); err != nil {
		t.Fatalf("restore: %v", err)
	}
	v, ok, _ := restored.Get("ns", "k1")
	if !ok || string(v) != "one" {
		t.Fatalf("restored value mismatch: %q", v)
	}
	lm := restored.LastMeta()
	if lm.JobID != "job" || lm.GraphHash != "hash" || lm.CheckpointID != 7 {
		t.Fatalf("metadata lost: %+v", lm)
	}
	// Corrupted digest must fail restore.
	bad := art
	bad.SHA256 = "bad"
	if err := restored.Restore(ctx, bad); err == nil {
		t.Fatalf("digest mismatch should fail restore")
	}
	// Deterministic serialization: same state produces identical digest.
	b2 := NewMemoryBackend()
	_ = b2.Put("ns", "k1", []byte("one"))
	_ = b2.Put("ns", "k2", []byte("two"))
	meta2 := meta
	meta2.Path = filepath.Join(dir, "snap2.json")
	art2, err := b2.Snapshot(ctx, meta2)
	if err != nil {
		t.Fatal(err)
	}
	if art2.SHA256 != art.SHA256 {
		t.Fatalf("snapshot serialization not deterministic")
	}
}
