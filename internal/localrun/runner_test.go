package localrun_test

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

func TestLocalOrdersWindowMatchesOracle(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	fixtureDir := filepath.Join(dir, "fixtures")
	opts := source.DefaultGenerateOptions()
	opts.OutDir = fixtureDir
	opts.Orders = 240
	opts.Partitions = 3
	opts.EventIntervalMs = 500
	if _, err := source.GenerateOrdersPayments(opts); err != nil {
		t.Fatalf("generate: %v", err)
	}
	yamlSpec := fmt.Sprintf(`job: orders-test
parallelism: 3
sources:
  - id: orders
    type: jsonl
    path: %q
    prefix: orders
    partitions: 3
    out_of_order_ms: 0
operators:
  - {id: valid, type: filter, fn: amount_ge_100000}
  - {id: by_product, type: keyBy, field: product}
  - {id: minute, type: tumbling, size_ms: 60000, allowed_lateness_ms: 10000, fn: sum_count}
sink: {type: checkpoint_file}
checkpoint: {interval_ms: 1000, timeout_ms: 10000}
`, filepath.ToSlash(fixtureDir))
	spec, err := graph.Parse([]byte(yamlSpec))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := localrun.Run(ctx, spec, dataDir, transport.QueueConfig{MaxRecords: 64, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatalf("local run: %v", err)
	}
	if res.RecordsCommitted == 0 {
		t.Fatalf("expected committed records, got 0")
	}
	expectedPath := filepath.Join(dir, "expected.jsonl")
	n, err := oracle.WriteExpected(spec, expectedPath)
	if err != nil {
		t.Fatalf("oracle: %v", err)
	}
	t.Logf("local run: committed=%d side=%d checkpoints=%d elapsed=%dms oracle_rows=%d", res.RecordsCommitted, res.SideRecords, res.Checkpoints, res.ElapsedMs, n)
	store := checkpoint.NewStore(dataDir)
	hash, _ := graph.GraphHash(spec)
	stats, err := sink.VerifyCommitted(store, "orders-test", hash, expectedPath)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if _, err = localrun.Run(ctx, spec, dataDir, transport.DefaultQueueConfig()); err == nil {
		t.Fatal("overwrote a committed job")
	}
	if !stats.Passed {
		t.Fatalf("verification failed: %+v", stats)
	}
}
