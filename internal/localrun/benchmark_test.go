package localrun_test

import (
	"context"
	"fmt"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/localrun"
	"github.com/streamforge/streamforge/internal/source"
	"github.com/streamforge/streamforge/internal/transport"
	"path/filepath"
	"testing"
)

// Each iteration includes task creation, file input and the final durable checkpoint.
func BenchmarkWindow(b *testing.B) {
	root := b.TempDir()
	opts := source.DefaultGenerateOptions()
	opts.OutDir = filepath.Join(root, "fixtures")
	opts.Orders = 10000
	opts.Partitions = 3
	if _, err := source.GenerateOrdersPayments(opts); err != nil {
		b.Fatal(err)
	}
	for _, p := range []int{1, 3} {
		b.Run(fmt.Sprintf("P%d", p), func(b *testing.B) {
			spec, err := graph.Parse([]byte(fmt.Sprintf(`job: bench
parallelism: %d
sources:
 - {id: orders, type: jsonl, path: %q, partitions: 3}
operators:
 - {id: product, type: keyBy, field: product}
 - {id: totals, type: tumbling, size_ms: 60000, fn: sum_count}
sink: {type: checkpoint_file}
checkpoint: {interval_ms: 5000, timeout_ms: 30000}
`, p, filepath.ToSlash(opts.OutDir))))
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := localrun.Run(context.Background(), spec, filepath.Join(root, fmt.Sprintf("p%d-%d-%d", p, b.N, i)), transport.DefaultQueueConfig())
				if err != nil {
					b.Fatal(err)
				}
				if res.RecordsCommitted == 0 {
					b.Fatal("no rows")
				}
			}
			b.ReportMetric(float64(opts.Orders*b.N)/b.Elapsed().Seconds(), "events/s")
		})
	}
}
