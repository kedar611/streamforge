package checkpoint

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
)

// Store manages checkpoint artifacts and committed manifests on the shared durable volume.
type Store struct {
	DataDir string
}

func NewStore(dataDir string) *Store {
	return &Store{DataDir: dataDir}
}

// Resolve converts a manifest-relative slash path into a local absolute path.
func (s *Store) Resolve(rel string) string {
	return filepath.Join(s.DataDir, filepath.FromSlash(rel))
}

// SafeRel validates that a relative path stays inside the data directory.
func SafeRel(rel string) error {
	if rel == "" {
		return errors.New("empty relative path")
	}
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") || strings.HasPrefix(rel, "\\") {
		return fmt.Errorf("absolute path not allowed: %s", rel)
	}
	cleaned := filepath.ToSlash(filepath.Clean(filepath.FromSlash(rel)))
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return fmt.Errorf("path escapes data dir: %s", rel)
	}
	return nil
}

func attemptPrefix(jobID string, attempt uint64) string {
	return fmt.Sprintf("checkpoints/%s/attempt-%d", jobID, attempt)
}

// TaskStateRel is the state artifact path for a task at a checkpoint.
func (s *Store) TaskStateRel(jobID string, attempt, checkpointID uint64, taskID string) string {
	return fmt.Sprintf("%s/c-%d/%s.json", attemptPrefix(jobID, attempt), checkpointID, taskID)
}

// TaskStatePath is the absolute state artifact path for a task at a checkpoint.
func (s *Store) TaskStatePath(jobID string, attempt, checkpointID uint64, taskID string) string {
	return s.Resolve(s.TaskStateRel(jobID, attempt, checkpointID, taskID))
}

// SinkStagingRel is the staging chunk path written during a checkpoint interval.
func (s *Store) SinkStagingRel(jobID string, attempt uint64, taskID string) string {
	return fmt.Sprintf("%s/staging/%s.jsonl", attemptPrefix(jobID, attempt), taskID)
}

// SinkStagingPath is the absolute staging chunk path.
func (s *Store) SinkStagingPath(jobID string, attempt uint64, taskID string) string {
	return s.Resolve(s.SinkStagingRel(jobID, attempt, taskID))
}

// SinkChunkRel is the durable chunk path of a sink task for a checkpoint.
func (s *Store) SinkChunkRel(jobID string, attempt, checkpointID uint64, taskID string) string {
	return fmt.Sprintf("%s/c-%d/%s.jsonl", attemptPrefix(jobID, attempt), checkpointID, taskID)
}

// SinkChunkPath is the absolute durable chunk path.
func (s *Store) SinkChunkPath(jobID string, attempt, checkpointID uint64, taskID string) string {
	return s.Resolve(s.SinkChunkRel(jobID, attempt, checkpointID, taskID))
}

// AttemptDir is the absolute attempt directory.
func (s *Store) AttemptDir(jobID string, attempt uint64) string {
	return s.Resolve(attemptPrefix(jobID, attempt))
}

// CommitRel is the manifest path relative to the data dir.
func (s *Store) CommitRel(jobID string, checkpointID uint64) string {
	return fmt.Sprintf("commits/%s/%d.json", jobID, checkpointID)
}

// CommitPath is the absolute manifest path.
func (s *Store) CommitPath(jobID string, checkpointID uint64) string {
	return s.Resolve(s.CommitRel(jobID, checkpointID))
}
