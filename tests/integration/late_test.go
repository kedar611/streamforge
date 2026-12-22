package integration

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/localrun"
	"github.com/streamforge/streamforge/internal/oracle"
	"github.com/streamforge/streamforge/internal/sink"
	"github.com/streamforge/streamforge/internal/transport"
)

func writeRawPartition(t *testing.T, dir, prefix string, lines []string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir fixtures: %v", err)
	}
	content := ""
	for _, l := range lines {
		content += l + "\n"
	}
	writeFile(t, dir, prefix+"-0.jsonl", content)
}

func windowSinglePartitionSpec(jobID, fixtureDir string, required []string, maxBytes int) string {
	req := ""
	if len(required) > 0 {
		req = "\n    required_fields: [" + strings.Join(required, ", ") + "]"
	}
	return fmt.Sprintf(`job: %s
parallelism: 2
sources:
  - id: orders
    type: jsonl
    path: %q
    prefix: orders
    partitions: 1
    out_of_order_ms: 10000
    max_record_bytes: %d%s
operators:
  - {id: accept, type: filter, fn: accept_all}
  - {id: by_product, type: keyBy, field: product}
  - {id: minute, type: tumbling, size_ms: 60000, allowed_lateness_ms: 10000, fn: sum_count}
sink: {type: checkpoint_file}
checkpoint: {interval_ms: 1000, timeout_ms: 10000}
`, jobID, filepath.ToSlash(fixtureDir), maxBytes, req)
}

func TestLateDataMainAndSideOutput(t *testing.T) {
	base := int64(1767261600000) // 2026-01-01T10:00:00Z
	line := func(offsetSec int64, amount int64) string {
		return fmt.Sprintf(`{"event_time_ms":%d,"payload":{"order_id":"o-%d","product":"P","amount_paise":%d}}`, base+offsetSec*1000, offsetSec, amount)
	}
	lines := []string{
		line(5, 100),   // W0
		line(50, 200),  // W0
		line(35, 300),  // W0 out-of-order, accepted late
		line(72, 400),  // W1 10:01:12
		line(90, 500),  // W1 10:01:30 -> watermark 10:01:20 fires W0 (600)
		line(30, 700),  // W0 too late -> late side output
		line(75, 800),  // W1 accepted late
		line(150, 900), // W2 10:02:30 -> watermark 10:02:20 fires W1 (1700)
	}
	dir := t.TempDir()
	fixtureDir := filepath.Join(dir, "fixtures")
	writeRawPartition(t, fixtureDir, "orders", lines)
	specYAML := windowSinglePartitionSpec("late-job", fixtureDir, nil, 1<<20)
	spec, err := graph.Parse([]byte(specYAML))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	dataDir := filepath.Join(dir, "data")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := localrun.Run(ctx, spec, dataDir, transport.QueueConfig{MaxRecords: 64, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatalf("local run: %v", err)
	}
	store := checkpoint.NewStore(dataDir)
	expectedPath := filepath.Join(dir, "expected.jsonl")
	rows, err := oracle.WriteExpected(spec, expectedPath)
	if err != nil {
		t.Fatalf("oracle: %v", err)
	}
	if rows != 3 {
		t.Fatalf("oracle expected 3 window rows, got %d", rows)
	}
	stats, err := sink.VerifyCommitted(store, "late-job", res.GraphHash, expectedPath)
	if err != nil || !stats.Passed {
		t.Fatalf("main verification failed: err=%v stats=%+v", err, stats)
	}
	main, err := sink.ReadCommitted(store, "late-job", res.GraphHash, "main", 0)
	if err != nil {
		t.Fatalf("read main: %v", err)
	}
	wantSums := map[int64]int64{0: 600, 60000: 1700, 120000: 900}
	for _, rec := range main.Records {
		var row struct {
			Payload struct {
				WindowStartMs int64 `json:"window_start_ms"`
				Sum           int64 `json:"sum_paise"`
			} `json:"payload"`
		}
		if err := jsonUnmarshal(rec.Payload, &row); err != nil {
			t.Fatalf("decode row: %v", err)
		}
		if row.Payload.Sum != wantSums[row.Payload.WindowStartMs-base] {
			t.Fatalf("window %d sum=%d, want %d", row.Payload.WindowStartMs-base, row.Payload.Sum, wantSums[row.Payload.WindowStartMs-base])
		}
	}
	late, err := sink.ReadCommitted(store, "late-job", res.GraphHash, "late", 0)
	if err != nil {
		t.Fatalf("read late: %v", err)
	}
	if late.Total != 1 || len(late.Records) != 1 {
		t.Fatalf("expected 1 late record, got total=%d len=%d", late.Total, len(late.Records))
	}
	payload := string(late.Records[0].Payload)
	if !contains(payload, `"reason":"window_expired"`) || !contains(payload, fmt.Sprintf(`"event_time_ms":%d`, base+30000)) {
		t.Fatalf("unexpected late record payload: %s", payload)
	}
}
