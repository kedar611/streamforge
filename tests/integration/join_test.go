package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/localrun"
	"github.com/streamforge/streamforge/internal/oracle"
	"github.com/streamforge/streamforge/internal/sink"
	"github.com/streamforge/streamforge/internal/source"
	"github.com/streamforge/streamforge/internal/transport"
)

func joinSpec(jobID, fixtureDir string) string {
	return fmt.Sprintf(`job: %s
parallelism: 3
sources:
  - {id: orders, type: jsonl, path: %q, prefix: orders, partitions: 3, out_of_order_ms: 0}
  - {id: payments, type: jsonl, path: %q, prefix: payments, partitions: 3, out_of_order_ms: 510000}
operators:
  - {id: order_key, type: keyBy, input: orders, field: order_id}
  - {id: payment_key, type: keyBy, input: payments, field: order_id}
  - {id: join, type: join, inputs: [order_key, payment_key], interval_ms: 120000, grace_ms: 300000, max_buffer_records: 5000}
sink: {type: checkpoint_file}
checkpoint: {interval_ms: 400, timeout_ms: 15000}
limits: {max_attempts: 5}
`, jobID, filepath.ToSlash(fixtureDir), filepath.ToSlash(fixtureDir))
}

func TestJoinPipelineLocalAndDistributedMatchOracle(t *testing.T) {
	dir := t.TempDir()
	fixtureDir := filepath.Join(dir, "fixtures")
	opts := source.DefaultGenerateOptions()
	opts.OutDir = fixtureDir
	opts.Orders = 120
	opts.Payments = 120
	opts.Partitions = 3
	opts.EventIntervalMs = 250
	if _, err := source.GenerateOrdersPayments(opts); err != nil {
		t.Fatalf("generate: %v", err)
	}
	localSpecYAML := joinSpec("join-local", fixtureDir)
	localSpec, err := graph.Parse([]byte(localSpecYAML))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	localDir := filepath.Join(dir, "data-local")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := localrun.Run(ctx, localSpec, localDir, transport.QueueConfig{MaxRecords: 64, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatalf("local join run: %v", err)
	}
	expectedPath := filepath.Join(dir, "expected-join.jsonl")
	rows, err := oracle.WriteExpected(localSpec, expectedPath)
	if err != nil {
		t.Fatalf("oracle join: %v", err)
	}
	if rows != 87 {
		t.Fatalf("expected 87 matches for seed 42, got %d", rows)
	}
	store := checkpoint.NewStore(localDir)
	stats, err := sink.VerifyCommitted(store, "join-local", res.GraphHash, expectedPath)
	if err != nil || !stats.Passed {
		t.Fatalf("local join verification failed: err=%v stats=%+v", err, stats)
	}

	c := newCluster(t, 3, 10, 1500*time.Millisecond)
	distFixture := filepath.Join(c.dir, "fixtures")
	copts := opts
	copts.OutDir = distFixture
	if _, err := source.GenerateOrdersPayments(copts); err != nil {
		t.Fatalf("generate dist fixtures: %v", err)
	}
	distYAML := joinSpec("join-dist", distFixture)
	if err := c.submit(distYAML); err != nil {
		t.Fatalf("submit join: %v", err)
	}
	c.waitJobState("join-dist", "FINISHED")
	dSpec, _ := graph.Parse([]byte(distYAML))
	distExpected := filepath.Join(dir, "expected-join-dist.jsonl")
	if _, err := oracle.WriteExpected(dSpec, distExpected); err != nil {
		t.Fatalf("oracle dist join: %v", err)
	}
	distStore := checkpoint.NewStore(c.dataDir)
	distStats, err := sink.VerifyCommitted(distStore, "join-dist", "", distExpected)
	if err != nil || !distStats.Passed {
		t.Fatalf("distributed join verification failed: err=%v stats=%+v", err, distStats)
	}
	if distStats.ActualRows != rows {
		t.Fatalf("distributed join rows %d != local join rows %d", distStats.ActualRows, rows)
	}
}
