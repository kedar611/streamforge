package sink

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/core"
)

// NormalizeKind maps empty kind to "main".
func NormalizeKind(kind string) string {
	if kind == "" {
		return "main"
	}
	return kind
}

// ReadCommittedResult is a batch of committed output records read from the manifest chain.
type ReadCommittedResult struct {
	JobID       string              `json:"job_id"`
	Kind        string              `json:"kind"`
	Records     []core.OutputRecord `json:"records"`
	Total       int64               `json:"total"`
	Checkpoints []uint64            `json:"checkpoints"`
	Manifests   int                 `json:"manifests"`
}

// ReadCommitted follows the validated committed manifest chain and reads referenced
// output chunks of the requested kind ("main", "late" or "reject"). limit <= 0 reads all.
func ReadCommitted(store *checkpoint.Store, jobID, graphHash, kind string, limit int) (*ReadCommittedResult, error) {
	kind = NormalizeKind(kind)
	manifests, err := store.ListManifests(jobID)
	if err != nil {
		return nil, err
	}
	if err := checkpoint.ValidateChain(manifests, jobID, graphHash); err != nil {
		return nil, fmt.Errorf("committed manifest chain invalid: %w", err)
	}
	res := &ReadCommittedResult{JobID: jobID, Kind: kind, Records: []core.OutputRecord{}, Manifests: len(manifests)}
	for _, m := range manifests {
		res.Checkpoints = append(res.Checkpoints, m.CheckpointID)
		for _, ch := range m.SinkChunks {
			if NormalizeKind(ch.Kind) != kind {
				continue
			}
			res.Total += ch.Records
			if limit > 0 && len(res.Records) >= limit {
				continue
			}
			abs := store.Resolve(ch.Path)
			f, err := os.Open(abs)
			if err != nil {
				return nil, fmt.Errorf("open committed chunk %s: %w", ch.Path, err)
			}
			sc := bufio.NewScanner(f)
			sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
			for sc.Scan() {
				if limit > 0 && len(res.Records) >= limit {
					break
				}
				line := sc.Bytes()
				if len(line) == 0 {
					continue
				}
				var rec core.OutputRecord
				if err := json.Unmarshal(line, &rec); err != nil {
					f.Close()
					return nil, fmt.Errorf("decode committed record in %s: %w", ch.Path, err)
				}
				res.Records = append(res.Records, rec)
			}
			scanErr := sc.Err()
			f.Close()
			if scanErr != nil {
				return nil, fmt.Errorf("scan committed chunk %s: %w", ch.Path, scanErr)
			}
		}
	}
	return res, nil
}
