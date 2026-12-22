package checkpoint

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// CleanupUncommitted removes staged files and uncommitted artifacts that are not
// reachable from any committed manifest. It never deletes a state artifact or output
// chunk referenced by a committed manifest, and it never touches the current attempt.
// Returns the list of removed paths (relative to the data dir).
func (s *Store) CleanupUncommitted(jobID string, currentAttempt uint64) ([]string, error) {
	manifests, err := s.ListManifests(jobID)
	if err != nil {
		return nil, err
	}
	committedCheckpoints := map[uint64]bool{}
	for _, m := range manifests {
		committedCheckpoints[m.CheckpointID] = true
	}
	jobDir := s.Resolve("checkpoints/" + jobID)
	entries, err := os.ReadDir(jobDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var removed []string
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "attempt-") {
			continue
		}
		attempt, err := strconv.ParseUint(strings.TrimPrefix(e.Name(), "attempt-"), 10, 64)
		if err != nil {
			continue
		}
		if attempt == currentAttempt {
			continue
		}
		attemptRel := "checkpoints/" + jobID + "/" + e.Name()
		attemptAbs := s.Resolve(attemptRel)
		subEntries, err := os.ReadDir(attemptAbs)
		if err != nil {
			return removed, err
		}
		for _, sub := range subEntries {
			subRel := attemptRel + "/" + sub.Name()
			subAbs := s.Resolve(subRel)
			if sub.Name() == "staging" {
				// Staging chunks are never referenced by committed manifests.
				if err := os.RemoveAll(subAbs); err != nil {
					return removed, err
				}
				removed = append(removed, subRel)
				continue
			}
			if strings.HasPrefix(sub.Name(), "c-") {
				cpStr := strings.TrimPrefix(sub.Name(), "c-")
				cp, err := strconv.ParseUint(cpStr, 10, 64)
				if err != nil {
					continue
				}
				if committedCheckpoints[cp] {
					continue // reachable from a committed manifest: keep
				}
				if err := os.RemoveAll(subAbs); err != nil {
					return removed, err
				}
				removed = append(removed, subRel)
			}
		}
		// Remove the attempt directory if it is now empty.
		if rest, err := os.ReadDir(attemptAbs); err == nil && len(rest) == 0 {
			if err := os.Remove(attemptAbs); err == nil {
				removed = append(removed, attemptRel)
			}
		}
	}
	return removed, nil
}

// ReferencedArtifacts returns all artifact and chunk paths reachable from committed manifests.
func (s *Store) ReferencedArtifacts(jobID string) (map[string]bool, error) {
	manifests, err := s.ListManifests(jobID)
	if err != nil {
		return nil, err
	}
	refs := map[string]bool{}
	for _, m := range manifests {
		for _, p := range m.Participants {
			refs[filepath.ToSlash(p.StateArtifact.Path)] = true
		}
		for _, c := range m.SinkChunks {
			refs[filepath.ToSlash(c.Path)] = true
		}
	}
	return refs, nil
}
