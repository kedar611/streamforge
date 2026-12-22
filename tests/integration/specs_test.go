package integration

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/oracle"
	"github.com/streamforge/streamforge/internal/sink"
)

func windowSlowSpec(jobID, fixtureDir string, parallelism, partitions int, sizeMs, latenessMs, sinkDelayMs, intervalMs int) string {
	return fmt.Sprintf(`job: %s
parallelism: %d
sources:
  - id: orders
    type: jsonl
    path: %q
    prefix: orders
    partitions: %d
    out_of_order_ms: 0
operators:
  - {id: valid, type: filter, fn: amount_ge_100000}
  - {id: by_product, type: keyBy, field: product}
  - {id: minute, type: tumbling, size_ms: %d, allowed_lateness_ms: %d, fn: sum_count}
sink: {type: checkpoint_file, slow_record_delay_ms: %d}
checkpoint: {interval_ms: %d, timeout_ms: 15000}
limits: {max_attempts: 6}
`, jobID, parallelism, filepath.ToSlash(fixtureDir), partitions, sizeMs, latenessMs, sinkDelayMs, intervalMs)
}

func verifyAgainstOracle(t *testing.T, c *testCluster, jobID, specYAML string) int {
	t.Helper()
	spec, err := graph.Parse([]byte(specYAML))
	if err != nil {
		t.Fatalf("parse spec: %v", err)
	}
	expectedPath := filepath.Join(c.dir, "expected-"+jobID+".jsonl")
	rows, err := oracle.WriteExpected(spec, expectedPath)
	if err != nil {
		t.Fatalf("oracle %s: %v", jobID, err)
	}
	store := checkpoint.NewStore(c.dataDir)
	stats, err := sink.VerifyCommitted(store, jobID, "", expectedPath)
	if err != nil {
		t.Fatalf("verify %s: %v", jobID, err)
	}
	if !stats.Passed {
		t.Fatalf("verification failed for %s: %+v", jobID, stats)
	}
	return rows
}
