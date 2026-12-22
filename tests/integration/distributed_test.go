package integration

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/oracle"
	"github.com/streamforge/streamforge/internal/sink"
)

func ordersWindowSpec(jobID, fixtureDir string, parallelism, partitions int, sinkExtra string, intervalMs int) string {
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
  - {id: minute, type: tumbling, size_ms: 60000, allowed_lateness_ms: 10000, fn: sum_count}
sink: {type: checkpoint_file%s}
checkpoint: {interval_ms: %d, timeout_ms: 15000}
limits: {max_attempts: 6}
`, jobID, parallelism, filepath.ToSlash(fixtureDir), partitions, sinkExtra, intervalMs)
}

func TestDistributedOrdersWindowMatchesOracle(t *testing.T) {
	c := newCluster(t, 3, 8, 1500*time.Millisecond)
	c.generateOrders(240, 3, false)
	jobID := "orders-dist"
	specYAML := ordersWindowSpec(jobID, c.fixtureDir(), 3, 3, "", 400)
	if err := c.submit(specYAML); err != nil {
		t.Fatalf("submit: %v", err)
	}
	c.waitJobState(jobID, "FINISHED")

	spec, err := graph.Parse([]byte(specYAML))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	expectedPath := filepath.Join(c.dir, "expected.jsonl")
	rows, err := oracle.WriteExpected(spec, expectedPath)
	if err != nil {
		t.Fatalf("oracle: %v", err)
	}
	store := checkpoint.NewStore(c.dataDir)
	hash, _ := graph.GraphHash(spec)
	stats, err := sink.VerifyCommitted(store, jobID, hash, expectedPath)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if !stats.Passed {
		t.Fatalf("verification failed: %+v", stats)
	}
	if stats.ActualRows == 0 || stats.ActualRows != rows {
		t.Fatalf("expected %d rows, got %d", rows, stats.ActualRows)
	}

	// REST results endpoint must expose committed output.
	body, status, err := c.httpDo("GET", "/api/v1/jobs/"+jobID+"/results?limit=1000", nil)
	if err != nil || status != 200 {
		t.Fatalf("results endpoint: status=%d err=%v", status, err)
	}
	var res struct {
		Total   int64 `json:"total"`
		Records []struct {
			ID string `json:"id"`
		} `json:"records"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		t.Fatalf("decode results: %v", err)
	}
	if res.Total != int64(rows) || len(res.Records) != rows {
		t.Fatalf("results endpoint total=%d records=%d want %d", res.Total, len(res.Records), rows)
	}

	// Checkpoint history must contain committed records.
	cbody, _, _ := c.httpDo("GET", "/api/v1/jobs/"+jobID+"/checkpoints", nil)
	if !strings.Contains(string(cbody), `"COMMITTED"`) {
		t.Fatalf("checkpoint history missing COMMITTED entries: %s", string(cbody))
	}
	// Worker assignments must span all three workers for P=3.
	wbody, _, _ := c.httpDo("GET", "/api/v1/workers", nil)
	active := 0
	var resp struct {
		Workers []struct {
			Status    string `json:"status"`
			SlotsUsed int    `json:"slots_used"`
			Tasks     []string `json:"tasks"`
		} `json:"workers"`
	}
	_ = json.Unmarshal(wbody, &resp)
	for _, w := range resp.Workers {
		if w.Status == "ACTIVE" {
			active++
		}
	}
	if active != 3 {
		t.Fatalf("expected 3 active workers, got %d", active)
	}
}
