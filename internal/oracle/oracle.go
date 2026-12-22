package oracle

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/graph"
)

// Compute independently calculates the expected committed output rows for a job.
// Supported shapes: single-source chained filter/map/keyBy -> tumbling -> sink, and
// two-source chained filter/map/keyBy -> join -> sink.
func Compute(spec *graph.JobSpec) ([]core.OutputRecord, error) {
	norm := spec.Normalize()
	if err := graph.Validate(norm); err != nil {
		return nil, err
	}
	for _, op := range norm.Operators {
		if op.Type == "join" {
			if norm.Sink.Input != op.ID {
				return nil, fmt.Errorf("oracle: join operator must feed the sink directly (sink input is %q)", norm.Sink.Input)
			}
			if len(op.Inputs) != 2 {
				return nil, errors.New("oracle: join requires two inputs")
			}
			leftSrc, leftChain, err := walkLinear(norm, op.Inputs[0])
			if err != nil {
				return nil, err
			}
			rightSrc, rightChain, err := walkLinear(norm, op.Inputs[1])
			if err != nil {
				return nil, err
			}
			if chainKeyField(leftChain) == "" || chainKeyField(rightChain) == "" {
				return nil, errors.New("oracle: join inputs must be keyed with keyBy")
			}
			return ComputeJoin(norm, op, leftChain, rightChain, leftSrc, rightSrc)
		}
	}
	for _, op := range norm.Operators {
		if op.Type == "tumbling" {
			if norm.Sink.Input != op.ID {
				return nil, fmt.Errorf("oracle: tumbling operator must feed the sink directly (sink input is %q)", norm.Sink.Input)
			}
			src, chain, err := walkLinear(norm, op.Input)
			if err != nil {
				return nil, err
			}
			if chainKeyField(chain) == "" {
				return nil, errors.New("oracle: tumbling window requires a keyBy upstream")
			}
			return ComputeWindow(norm, op, chain, src)
		}
	}
	return nil, errors.New("oracle: unsupported pipeline (expected a tumbling window or join pipeline)")
}

// WriteExpected writes expected output rows as JSONL sorted by record ID.
func WriteExpected(spec *graph.JobSpec, path string) (int, error) {
	records, err := Compute(spec)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return 0, err
	}
	f, err := os.Create(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	for _, rec := range records {
		b, err := json.Marshal(rec)
		if err != nil {
			return 0, err
		}
		if _, err := f.Write(append(b, '\n')); err != nil {
			return 0, err
		}
	}
	return len(records), f.Sync()
}
