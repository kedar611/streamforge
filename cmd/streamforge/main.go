// Command streamforge is the StreamForge CLI (Blueprint Page 19).
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const version = "0.1.0"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	var err error
	switch cmd {
	case "validate":
		err = cmdValidate(args)
	case "submit":
		err = cmdSubmit(args)
	case "jobs":
		err = cmdJobs(args)
	case "status":
		err = cmdStatus(args)
	case "checkpoint":
		err = cmdCheckpoint(args)
	case "results":
		err = cmdResults(args)
	case "verify":
		err = cmdVerify(args)
	case "cancel":
		err = cmdCancel(args)
	case "run":
		err = cmdRun(args)
	case "generate":
		err = cmdGenerate(args)
	case "oracle":
		err = cmdOracle(args)
	case "version", "--version", "-v":
		fmt.Printf("streamforge %s\n", version)
	case "help", "--help", "-h":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Print(`StreamForge CLI - distributed real-time stream processing engine

Usage:
  streamforge <command> [flags]

Commands:
  validate   -job <file>                         Validate a job YAML/JSON specification
  submit     -job <file> [-coordinator URL]      Submit a job to the coordinator
  jobs       [-coordinator URL]                  List jobs
  status     -id <job> [-coordinator URL]        Show job status and task details
  checkpoint -id <job> [-coordinator URL]        Trigger a checkpoint now
  results    -id <job> [--committed] [--late] [--rejected] [--limit N] [--json]
  verify     -id <job> -expected <file> [-data-dir DIR] [--json]
  cancel     -id <job> [-coordinator URL]        Cancel a job
  run        -job <file> [-data-dir DIR]         Run a finite job locally (in-process)
  generate   -out <dir> [-orders N] [-payments N] [-partitions P] [-seed S]
  oracle     -job <file> -out <expected.jsonl>   Compute expected results independently
  version
`)
}

func defaultCoordinator() string {
	if v := os.Getenv("SF_COORDINATOR_URL"); v != "" {
		return strings.TrimRight(v, "/")
	}
	return "http://localhost:8080"
}

func httpClient() *http.Client { return &http.Client{Timeout: 30 * time.Second} }

func doJSON(method, url string, body []byte) ([]byte, int, error) {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		return nil, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/x-yaml")
	}
	resp, err := httpClient().Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("request %s %s failed: %w (is the coordinator running?)", method, url, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if resp.StatusCode >= 400 {
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(data, &e) == nil && e.Error != "" {
			return data, resp.StatusCode, fmt.Errorf("%s", e.Error)
		}
		return data, resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	return data, resp.StatusCode, nil
}

func prettyJSON(data []byte) error {
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		fmt.Println(string(data))
		return nil
	}
	out, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(out))
	return nil
}
