package checkpoint

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/streamforge/streamforge/internal/state"
)

// WriteManifest publishes a manifest by temp-file fsync + atomic rename + dir fsync.
func (s *Store) WriteManifest(m *Manifest) (string, error) {
	if m == nil {
		return "", errors.New("nil manifest")
	}
	if m.Version == 0 {
		m.Version = ManifestVersion
	}
	if m.CreatedAt.IsZero() {
		m.CreatedAt = time.Now().UTC()
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshal manifest: %w", err)
	}
	rel := s.CommitRel(m.JobID, m.CheckpointID)
	if _, err := state.WriteFileAtomic(s.Resolve(rel), data); err != nil {
		return "", err
	}
	return rel, nil
}

// ReadManifest loads a committed manifest for a job checkpoint.
func (s *Store) ReadManifest(jobID string, checkpointID uint64) (*Manifest, error) {
	data, err := os.ReadFile(s.CommitPath(jobID, checkpointID))
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decode manifest %s/%d: %w", jobID, checkpointID, err)
	}
	return &m, nil
}

// ListManifests returns committed manifests sorted by checkpoint ID.
func (s *Store) ListManifests(jobID string) ([]*Manifest, error) {
	dir := s.Resolve("commits/" + jobID)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var ids []uint64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		idStr := strings.TrimSuffix(e.Name(), ".json")
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]*Manifest, 0, len(ids))
	for _, id := range ids {
		m, err := s.ReadManifest(jobID, id)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

// LatestManifest returns the highest-ID committed manifest, or nil if none exists.
func (s *Store) LatestManifest(jobID string) (*Manifest, error) {
	manifests, err := s.ListManifests(jobID)
	if err != nil || len(manifests) == 0 {
		return nil, err
	}
	return manifests[len(manifests)-1], nil
}

// ValidateChain verifies checkpoint IDs, parent links and graph hash compatibility.
func ValidateChain(manifests []*Manifest, jobID, graphHash string) error {
	var prev uint64
	for i, m := range manifests {
		if m.Version != ManifestVersion {
			return fmt.Errorf("manifest %d has unsupported version %d", m.CheckpointID, m.Version)
		}
		if m.JobID != jobID {
			return fmt.Errorf("manifest %d job mismatch: %s", m.CheckpointID, m.JobID)
		}
		if graphHash != "" && m.GraphHash != graphHash {
			return fmt.Errorf("manifest %d graph hash mismatch: snapshot %s job %s", m.CheckpointID, m.GraphHash, graphHash)
		}
		if m.CheckpointID <= prev {
			return fmt.Errorf("manifest checkpoint IDs not strictly increasing at %d", m.CheckpointID)
		}
		if i == 0 && m.ParentCheckpointID != 0 {
			return fmt.Errorf("first committed manifest %d has parent %d", m.CheckpointID, m.ParentCheckpointID)
		}
		if i > 0 && m.ParentCheckpointID != prev {
			return fmt.Errorf("manifest %d parent %d does not match previous committed checkpoint %d", m.CheckpointID, m.ParentCheckpointID, prev)
		}
		prev = m.CheckpointID
	}
	return nil
}
