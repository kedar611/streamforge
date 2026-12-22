package sink

import (
	"bufio"
	"fmt"
	"os"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/state"
)

// VerifyManifests checks every committed manifest participant artifact and sink chunk
// digest and record count.
func VerifyManifests(store *checkpoint.Store, jobID, graphHash string) ([]string, error) {
	manifests, err := store.ListManifests(jobID)
	if err != nil {
		return nil, err
	}
	var problems []string
	if err := checkpoint.ValidateChain(manifests, jobID, graphHash); err != nil {
		problems = append(problems, err.Error())
	}
	for _, m := range manifests {
		for _, p := range m.Participants {
			abs := store.Resolve(p.StateArtifact.Path)
			size, sha, err := state.FileSHA256(abs)
			if err != nil {
				problems = append(problems, fmt.Sprintf("manifest %d: state artifact missing: %s", m.CheckpointID, p.StateArtifact.Path))
				continue
			}
			if size != p.StateArtifact.Size || sha != p.StateArtifact.SHA256 {
				problems = append(problems, fmt.Sprintf("manifest %d: state artifact digest mismatch: %s", m.CheckpointID, p.StateArtifact.Path))
			}
		}
		for _, c := range m.SinkChunks {
			abs := store.Resolve(c.Path)
			size, sha, err := state.FileSHA256(abs)
			if err != nil {
				problems = append(problems, fmt.Sprintf("manifest %d: chunk missing: %s", m.CheckpointID, c.Path))
				continue
			}
			if size != c.Bytes || sha != c.SHA256 {
				problems = append(problems, fmt.Sprintf("manifest %d: chunk digest mismatch: %s", m.CheckpointID, c.Path))
				continue
			}
			recs, err := countLines(abs)
			if err != nil {
				problems = append(problems, fmt.Sprintf("manifest %d: chunk unreadable: %s", m.CheckpointID, c.Path))
				continue
			}
			if recs != c.Records {
				problems = append(problems, fmt.Sprintf("manifest %d: chunk record count mismatch: %s", m.CheckpointID, c.Path))
			}
		}
	}
	return problems, nil
}

func countLines(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	var n int64
	for sc.Scan() {
		if len(sc.Bytes()) > 0 {
			n++
		}
	}
	return n, sc.Err()
}
