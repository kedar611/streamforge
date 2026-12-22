package source

import "github.com/streamforge/streamforge/internal/graph"

func specForTest(dir string) graph.SourceSpec {
	return graph.SourceSpec{ID: "orders", Type: "jsonl", Path: dir, Prefix: "orders", Partitions: 1, MaxRecordBytes: 1 << 20}
}
