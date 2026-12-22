package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/streamforge/streamforge/internal/graph"
)

func cmdValidate(args []string) error {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	jobPath := fs.String("job", "", "job YAML/JSON file")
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
	norm := spec.Normalize()
	if err := graph.Validate(norm); err != nil {
		var ve *graph.ValidationError
		if errors.As(err, &ve) {
			fmt.Println("INVALID:")
			for _, p := range ve.Problems {
				fmt.Println("  -", p)
			}
			return fmt.Errorf("job is invalid")
		}
		return err
	}
	plan, err := graph.BuildPlan(norm)
	if err != nil {
		return err
	}
	hash, _ := graph.GraphHash(norm)
	fmt.Printf("VALID job=%s parallelism=%d tasks=%d nodes=%d edges=%d graph_hash=%s\n",
		norm.Job, norm.Parallelism, len(plan.Tasks), len(plan.Nodes), len(plan.Edges), hash)
	return nil
}

func cmdSubmit(args []string) error {
	fs := flag.NewFlagSet("submit", flag.ContinueOnError)
	jobPath := fs.String("job", "", "job YAML/JSON file")
	coord := fs.String("coordinator", defaultCoordinator(), "coordinator HTTP URL")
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
	body, _, err := doJSON("POST", strings.TrimRight(*coord, "/")+"/api/v1/jobs", data)
	if err != nil {
		return err
	}
	var detail struct {
		ID    string `json:"id"`
		State string `json:"state"`
		Tasks int    `json:"tasks_total"`
	}
	_ = json.Unmarshal(body, &detail)
	if detail.ID != "" {
		fmt.Printf("submitted job=%s state=%s tasks=%d\n", detail.ID, detail.State, detail.Tasks)
		return nil
	}
	return prettyJSON(body)
}

func cmdJobs(args []string) error {
	fs := flag.NewFlagSet("jobs", flag.ContinueOnError)
	coord := fs.String("coordinator", defaultCoordinator(), "coordinator HTTP URL")
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	body, _, err := doJSON("GET", strings.TrimRight(*coord, "/")+"/api/v1/jobs", nil)
	if err != nil {
		return err
	}
	if *asJSON {
		return prettyJSON(body)
	}
	var resp struct {
		Jobs []struct {
			ID                      string `json:"id"`
			State                   string `json:"state"`
			Attempt                 uint64 `json:"attempt"`
			TasksDone               int    `json:"tasks_done"`
			TasksTotal              int    `json:"tasks_total"`
			LastCommittedCheckpoint uint64 `json:"last_committed_checkpoint"`
			CommittedRecords        int64  `json:"committed_records"`
		} `json:"jobs"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return err
	}
	fmt.Printf("%-28s %-14s %-7s %-9s %-10s %s\n", "JOB", "STATE", "ATTEMPT", "TASKS", "CKPT", "RECORDS")
	for _, j := range resp.Jobs {
		fmt.Printf("%-28s %-14s %-7d %-9s %-10d %d\n", j.ID, j.State, j.Attempt,
			fmt.Sprintf("%d/%d", j.TasksDone, j.TasksTotal), j.LastCommittedCheckpoint, j.CommittedRecords)
	}
	return nil
}

func cmdCheckpoint(args []string) error {
	fs := flag.NewFlagSet("checkpoint", flag.ContinueOnError)
	id := fs.String("id", "", "job id")
	coord := fs.String("coordinator", defaultCoordinator(), "coordinator HTTP URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *id == "" {
		return fmt.Errorf("-id is required")
	}
	body, _, err := doJSON("POST", strings.TrimRight(*coord, "/")+"/api/v1/jobs/"+url.PathEscape(*id)+"/checkpoint", []byte("{}"))
	if err != nil {
		return err
	}
	return prettyJSON(body)
}

func cmdCancel(args []string) error {
	fs := flag.NewFlagSet("cancel", flag.ContinueOnError)
	id := fs.String("id", "", "job id")
	coord := fs.String("coordinator", defaultCoordinator(), "coordinator HTTP URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *id == "" {
		return fmt.Errorf("-id is required")
	}
	body, _, err := doJSON("POST", strings.TrimRight(*coord, "/")+"/api/v1/jobs/"+url.PathEscape(*id)+"/cancel", []byte("{}"))
	if err != nil {
		return err
	}
	return prettyJSON(body)
}
