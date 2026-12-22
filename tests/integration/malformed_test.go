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
	"github.com/streamforge/streamforge/internal/sink"
	"github.com/streamforge/streamforge/internal/transport"
)

func TestMalformedRecordsRejected(t *testing.T) {
	base := int64(1767261600000)
	good := func(offsetSec int64, amount int64) string {
		return fmt.Sprintf(`{"event_time_ms":%d,"payload":{"order_id":"o-%d","product":"P","amount_paise":%d}}`, base+offsetSec*1000, offsetSec, amount)
	}
	lines := []string{
		good(1, 5000),
		`{not valid json`,
		`{"payload":{"order_id":"x","product":"P","amount_paise":100}}`,
		`{"event_time_ms":1767261605000,"payload":{"order_id":"y","amount_paise":100}}`,
		good(20, 7000),
	}
	dir := t.TempDir()
	fixtureDir := filepath.Join(dir, "fixtures")
	writeRawPartition(t, fixtureDir, "orders", lines)
	path := filepath.Join(fixtureDir, "orders-0.jsonl")
	appendNoNewline(t, path, `{"event_time_ms":1767261610000,"payload":{"order_id":"z","product":"P","amount_paise":100}}`)

	specYAML := windowSinglePartitionSpec("malformed-job", fixtureDir, []string{"product", "amount_paise"}, 1<<20)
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
	rejected, err := sink.ReadCommitted(store, "malformed-job", res.GraphHash, "reject", 0)
	if err != nil {
		t.Fatalf("read reject output: %v", err)
	}
	if rejected.Total != 4 {
		t.Fatalf("expected 4 rejected records, got %d", rejected.Total)
	}
	reasons := map[string]bool{}
	for _, r := range rejected.Records {
		for _, reason := range []string{"malformed_json", "missing_event_time", "missing_required_field", "incomplete_trailing_line"} {
			if contains(string(r.Payload), fmt.Sprintf(`"reason":"%s"`, reason)) {
				reasons[reason] = true
			}
		}
	}
	for _, want := range []string{"malformed_json", "missing_event_time", "missing_required_field", "incomplete_trailing_line"} {
		if !reasons[want] {
			t.Fatalf("missing reject reason %q", want)
		}
	}
	main, err := sink.ReadCommitted(store, "malformed-job", res.GraphHash, "main", 0)
	if err != nil || len(main.Records) != 1 {
		t.Fatalf("expected 1 aggregate row, err=%v rows=%d", err, len(main.Records))
	}
	if !contains(string(main.Records[0].Payload), `"sum_paise":12000`) || !contains(string(main.Records[0].Payload), `"count":2`) {
		t.Fatalf("unexpected aggregate: %s", string(main.Records[0].Payload))
	}
}
