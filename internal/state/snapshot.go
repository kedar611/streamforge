package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
)

// Snapshot writes an immutable, deterministically ordered snapshot file.
func (b *MemoryBackend) Snapshot(ctx context.Context, meta SnapshotMeta) (Artifact, error) {
	if err := ctx.Err(); err != nil {
		return Artifact{}, err
	}
	if meta.Path == "" {
		return Artifact{}, errors.New("snapshot meta has empty path")
	}
	if meta.SchemaVersion == 0 {
		meta.SchemaVersion = SchemaVersion
	}
	b.mu.RLock()
	entries := make([]entry, 0, len(b.entries))
	for k, v := range b.entries {
		cp := make([]byte, len(v))
		copy(cp, v)
		entries = append(entries, entry{Namespace: k.namespace, Key: k.key, Value: cp})
	}
	b.mu.RUnlock()
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Namespace != entries[j].Namespace {
			return entries[i].Namespace < entries[j].Namespace
		}
		return entries[i].Key < entries[j].Key
	})
	sf := snapshotFile{Meta: meta, Entries: entries}
	data, err := json.Marshal(sf)
	if err != nil {
		return Artifact{}, fmt.Errorf("marshal snapshot: %w", err)
	}
	art, err := WriteFileAtomic(meta.Path, data)
	if err != nil {
		return Artifact{}, err
	}
	art.Records = len(entries)
	b.mu.Lock()
	b.lastMeta = meta
	b.mu.Unlock()
	return art, nil
}

// Restore verifies the artifact digest and replaces backend entries from the snapshot.
func (b *MemoryBackend) Restore(ctx context.Context, artifact Artifact) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if artifact.Path == "" {
		return errors.New("restore artifact has empty path")
	}
	data, err := os.ReadFile(artifact.Path)
	if err != nil {
		return fmt.Errorf("read snapshot %s: %w", artifact.Path, err)
	}
	if artifact.Size > 0 && int64(len(data)) != artifact.Size {
		return fmt.Errorf("snapshot %s size mismatch: got %d want %d", artifact.Path, len(data), artifact.Size)
	}
	digest := SHA256Hex(data)
	if artifact.SHA256 != "" && digest != artifact.SHA256 {
		return fmt.Errorf("snapshot %s sha256 mismatch: got %s want %s", artifact.Path, digest, artifact.SHA256)
	}
	var sf snapshotFile
	if err := json.Unmarshal(data, &sf); err != nil {
		return fmt.Errorf("decode snapshot %s: %w", artifact.Path, err)
	}
	if sf.Meta.SchemaVersion != SchemaVersion {
		return fmt.Errorf("unsupported snapshot schema version %d (want %d)", sf.Meta.SchemaVersion, SchemaVersion)
	}
	entries := make(map[nsKey][]byte, len(sf.Entries))
	for _, e := range sf.Entries {
		entries[nsKey{e.Namespace, e.Key}] = e.Value
	}
	b.mu.Lock()
	b.entries = entries
	b.lastMeta = sf.Meta
	b.mu.Unlock()
	return nil
}

// ReadSnapshotMeta reads only the metadata portion of a snapshot artifact.
func ReadSnapshotMeta(path string) (SnapshotMeta, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return SnapshotMeta{}, err
	}
	var sf snapshotFile
	if err := json.Unmarshal(data, &sf); err != nil {
		return SnapshotMeta{}, fmt.Errorf("decode snapshot %s: %w", path, err)
	}
	if sf.Meta.SchemaVersion != SchemaVersion {
		return SnapshotMeta{}, fmt.Errorf("unsupported snapshot schema version %d", sf.Meta.SchemaVersion)
	}
	return sf.Meta, nil
}
