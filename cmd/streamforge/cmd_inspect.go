package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"strings"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/sink"
)

func cmdStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	id := fs.String("id", "", "job id")
	coord := fs.String("coordinator", defaultCoordinator(), "coordinator HTTP URL")
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *id == "" {
		return fmt.Errorf("-id is required")
	}
	body, _, err := doJSON("GET", strings.TrimRight(*coord, "/")+"/api/v1/jobs/"+url.PathEscape(*id), nil)
	if err != nil {
		return err
	}
	if *asJSON {
		return prettyJSON(body)
	}
	var d struct {
		ID                      string `json:"id"`
		State                   string `json:"state"`
		Attempt                 uint64 `json:"attempt"`
		Parallelism             int    `json:"parallelism"`
		Error                   string `json:"error"`
		LastCommittedCheckpoint uint64 `json:"last_committed_checkpoint"`
		CommittedRecords        int64  `json:"committed_records"`
		RetryCount              int    `json:"retry_count"`
		Tasks                   []struct {
			TaskID   string `json:"task_id"`
			WorkerID string `json:"worker_id"`
			Status   string `json:"status"`
			Metrics  *struct {
				EventsRead   int64 `json:"events_read"`
				LateAccepted int64 `json:"late_accepted"`
				LateRejected int64 `json:"late_rejected"`
			} `json:"metrics"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(body, &d); err != nil {
		return err
	}
	fmt.Printf("job=%s state=%s attempt=%d parallelism=%d last_checkpoint=%d committed_records=%d recoveries=%d\n",
		d.ID, d.State, d.Attempt, d.Parallelism, d.LastCommittedCheckpoint, d.CommittedRecords, d.RetryCount)
	if d.Error != "" {
		fmt.Printf("error: %s\n", d.Error)
	}
	fmt.Printf("%-26s %-14s %-10s %-10s %-8s %s\n", "TASK", "WORKER", "STATUS", "READ", "LATE", "REJECTED")
	for _, t := range d.Tasks {
		var read, lateAcc, lateRej int64
		if t.Metrics != nil {
			read, lateAcc, lateRej = t.Metrics.EventsRead, t.Metrics.LateAccepted, t.Metrics.LateRejected
		}
		fmt.Printf("%-26s %-14s %-10s %-10d %-8d %d\n", t.TaskID, t.WorkerID, t.Status, read, lateAcc, lateRej)
	}
	return nil
}

func cmdResults(args []string) error {
	fs := flag.NewFlagSet("results", flag.ContinueOnError)
	id := fs.String("id", "", "job id")
	coord := fs.String("coordinator", defaultCoordinator(), "coordinator HTTP URL")
	committed := fs.Bool("committed", false, "read only committed manifest output (always true)")
	late := fs.Bool("late", false, "read committed late-data side output")
	rejected := fs.Bool("rejected", false, "read committed rejected/dead-letter side output")
	limit := fs.Int("limit", 100, "max records to display (0 = all)")
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	_ = committed
	if *id == "" {
		return fmt.Errorf("-id is required")
	}
	kind := "main"
	if *late {
		kind = "late"
	} else if *rejected {
		kind = "reject"
	}
	u := fmt.Sprintf("%s/api/v1/jobs/%s/results?kind=%s&limit=%d", strings.TrimRight(*coord, "/"), url.PathEscape(*id), kind, *limit)
	body, _, err := doJSON("GET", u, nil)
	if err != nil {
		return err
	}
	if *asJSON {
		return prettyJSON(body)
	}
	var res struct {
		Kind        string            `json:"kind"`
		Total       int64             `json:"total"`
		Checkpoints []uint64          `json:"checkpoints"`
		Records     []json.RawMessage `json:"records"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return err
	}
	fmt.Printf("job=%s kind=%s committed_checkpoints=%v total=%d showing=%d\n", *id, res.Kind, res.Checkpoints, res.Total, len(res.Records))
	for _, r := range res.Records {
		fmt.Println(string(r))
	}
	return nil
}

func cmdVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	id := fs.String("id", "", "job id")
	expected := fs.String("expected", "", "expected.jsonl produced by the oracle")
	dataDir := fs.String("data-dir", "data", "shared data directory containing commits/ and checkpoints/")
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *id == "" || *expected == "" {
		return fmt.Errorf("-id and -expected are required")
	}
	store := checkpoint.NewStore(*dataDir)
	stats, err := sink.VerifyCommitted(store, *id, "", *expected)
	if err != nil {
		return err
	}
	if *asJSON {
		b, _ := json.MarshalIndent(stats, "", "  ")
		fmt.Println(string(b))
	} else {
		fmt.Printf("VERIFY job=%s passed=%v expected_rows=%d actual_rows=%d missing=%d extra=%d duplicates=%d value_mismatches=%d manifest_problems=%d\n",
			*id, stats.Passed, stats.ExpectedRows, stats.ActualRows, len(stats.MissingRows), len(stats.ExtraRows),
			len(stats.DuplicateRows), len(stats.ValueMismatches), len(stats.ParticipantProblems))
		for _, p := range stats.ParticipantProblems {
			fmt.Println("  manifest problem:", p)
		}
		if len(stats.MissingRows) > 0 {
			fmt.Println("  missing:", strings.Join(stats.MissingRows, ", "))
		}
		if len(stats.ExtraRows) > 0 {
			fmt.Println("  extra:", strings.Join(stats.ExtraRows, ", "))
		}
		if len(stats.DuplicateRows) > 0 {
			fmt.Println("  duplicates:", strings.Join(stats.DuplicateRows, ", "))
		}
		if len(stats.ValueMismatches) > 0 {
			fmt.Println("  value mismatches:", strings.Join(stats.ValueMismatches, ", "))
		}
	}
	if !stats.Passed {
		return fmt.Errorf("committed output did not match expected results")
	}
	return nil
}
