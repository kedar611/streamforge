// Package state implements the keyed state backend and immutable snapshot artifacts
// (Blueprint Page 15).
package state

import (
	"context"
	"encoding/json"
	"sync"
)

// SchemaVersion is embedded in every snapshot artifact and validated on restore.
const SchemaVersion = 1

// Artifact describes an immutable snapshot file.
type Artifact struct {
	Path    string `json:"path"`
	Size    int64  `json:"size"`
	SHA256  string `json:"sha256"`
	Records int    `json:"records,omitempty"`
}

// SnapshotMeta identifies a snapshot (schema/version, job graph hash, task ID,
// checkpoint ID) and carries an absolute target Path plus operator Extra metadata.
type SnapshotMeta struct {
	SchemaVersion int             `json:"schema_version"`
	JobID         string          `json:"job_id"`
	GraphHash     string          `json:"graph_hash"`
	TaskID        string          `json:"task_id"`
	Attempt       uint64          `json:"attempt"`
	CheckpointID  uint64          `json:"checkpoint_id"`
	Extra         json.RawMessage `json:"extra,omitempty"`
	Path          string          `json:"-"`
}

// StateBackend is the state contract from Blueprint Page 15.
type StateBackend interface {
	Get(namespace, key string) ([]byte, bool, error)
	Put(namespace, key string, value []byte) error
	Delete(namespace, key string) error
	Snapshot(ctx context.Context, meta SnapshotMeta) (Artifact, error)
	Restore(ctx context.Context, artifact Artifact) error
}

type nsKey struct {
	namespace string
	key       string
}

type entry struct {
	Namespace string `json:"namespace"`
	Key       string `json:"key"`
	Value     []byte `json:"value"`
}

type snapshotFile struct {
	Meta    SnapshotMeta `json:"meta"`
	Entries []entry      `json:"entries"`
}

// MemoryBackend is a task-owned in-memory keyed state backend. Mutation is paused
// while the owning task takes a synchronous snapshot.
type MemoryBackend struct {
	mu       sync.RWMutex
	entries  map[nsKey][]byte
	lastMeta SnapshotMeta
}

func NewMemoryBackend() *MemoryBackend {
	return &MemoryBackend{entries: map[nsKey][]byte{}}
}

func (b *MemoryBackend) Get(namespace, key string) ([]byte, bool, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	v, ok := b.entries[nsKey{namespace, key}]
	if !ok {
		return nil, false, nil
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out, true, nil
}

func (b *MemoryBackend) Put(namespace, key string, value []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := make([]byte, len(value))
	copy(cp, value)
	b.entries[nsKey{namespace, key}] = cp
	return nil
}

func (b *MemoryBackend) Delete(namespace, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.entries, nsKey{namespace, key})
	return nil
}

// Bytes returns an approximate size of live keyed state.
func (b *MemoryBackend) Bytes() int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var total int64
	for k, v := range b.entries {
		total += int64(len(k.namespace) + len(k.key) + len(v))
	}
	return total
}

// EntryCount returns the number of live keyed entries.
func (b *MemoryBackend) EntryCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.entries)
}

// LastMeta returns the metadata of the last restored or snapshotted artifact.
func (b *MemoryBackend) LastMeta() SnapshotMeta {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.lastMeta
}
