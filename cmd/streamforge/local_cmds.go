package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/localrun"
	"github.com/streamforge/streamforge/internal/oracle"
	"github.com/streamforge/streamforge/internal/source"
	"github.com/streamforge/streamforge/internal/transport"
)

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	jobPath := fs.String("job", "", "job YAML/JSON file")
	dataDir := fs.String("data-dir", "data", "local data directory for checkpoints and commits")
	maxQueue := fs.Int("queue-records", 256, "bounded channel record limit")
	maxQueueBytes := fs.Int64("queue-bytes", 4<<20, "bounded channel byte limit")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *jobPath == "" {
		return fmt.Errorf("-job is required")
	}
	data, err := os.ReadFile(*jobPath)
	if err != nil {
		return err
	}
	spec, err := graph.Parse(data)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	res, err := localrun.Run(ctx, spec, *dataDir, transport.QueueConfig{MaxRecords: *maxQueue, MaxBytes: *maxQueueBytes})
	if err != nil {
		return err
	}
	fmt.Printf("FINISHED job=%s checkpoints=%d final_checkpoint=%d committed_records=%d side_records=%d elapsed_ms=%d\n",
		res.JobID, res.Checkpoints, res.FinalCheckpoint, res.RecordsCommitted, res.SideRecords, res.ElapsedMs)
	fmt.Printf("committed output: %s/commits/%s/\n", *dataDir, res.JobID)
	return nil
}

func cmdGenerate(args []string) error {
	opts := source.DefaultGenerateOptions()
	var orders, payments, partitions int
	var seed int64
	var start string
	var intervalMs, oooMs int64
	fs := flag.NewFlagSet("generate", flag.ContinueOnError)
	fs.StringVar(&opts.OutDir, "out", opts.OutDir, "output directory for JSONL partition files")
	fs.IntVar(&orders, "orders", 120, "number of order events")
	fs.IntVar(&payments, "payments", 0, "number of payment events (0 = no payments fixture)")
	fs.IntVar(&partitions, "partitions", 3, "number of source partitions")
	fs.Int64Var(&seed, "seed", 42, "deterministic seed")
	fs.StringVar(&start, "start", "2026-01-01T10:00:00Z", "fixture start time (RFC3339)")
	fs.Int64Var(&intervalMs, "interval-ms", 100, "base event spacing in milliseconds")
	fs.Int64Var(&oooMs, "out-of-order-ms", 0, "event timestamp jitter bound")
	if err := fs.Parse(args); err != nil {
		return err
	}
	startTime, err := time.Parse(time.RFC3339, start)
	if err != nil {
		return fmt.Errorf("parse -start: %w", err)
	}
	opts.Orders = orders
	opts.Payments = payments
	opts.Partitions = partitions
	opts.Seed = seed
	opts.StartTimeMs = startTime.UnixMilli()
	opts.EventIntervalMs = intervalMs
	opts.OutOfOrderMs = oooMs
	paths, err := source.GenerateOrdersPayments(opts)
	if err != nil {
		return err
	}
	fmt.Printf("generated %d partition file(s) in %s (orders=%d payments=%d partitions=%d seed=%d)\n",
		len(paths), opts.OutDir, orders, payments, partitions, seed)
	for _, p := range paths {
		fmt.Println(" ", p)
	}
	return nil
}

func cmdOracle(args []string) error {
	fs := flag.NewFlagSet("oracle", flag.ContinueOnError)
	jobPath := fs.String("job", "", "job YAML/JSON file")
	out := fs.String("out", "expected.jsonl", "expected output JSONL path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *jobPath == "" {
		return fmt.Errorf("-job is required")
	}
	data, err := os.ReadFile(*jobPath)
	if err != nil {
		return err
	}
	spec, err := graph.Parse(data)
	if err != nil {
		return err
	}
	rows, err := oracle.WriteExpected(spec, *out)
	if err != nil {
		return err
	}
	fmt.Printf("oracle: wrote %d expected row(s) to %s\n", rows, *out)
	return nil
}
