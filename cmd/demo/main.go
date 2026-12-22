// Command demo runs a local coordinator and three independent child processes.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/coordinator"
	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/oracle"
	"github.com/streamforge/streamforge/internal/sink"
	"github.com/streamforge/streamforge/internal/source"
	"github.com/streamforge/streamforge/internal/transport"
	"github.com/streamforge/streamforge/internal/worker"
)

var client = &http.Client{Timeout: 5 * time.Second}

func get(path string, v any) error {
	r, e := client.Get(path)
	if e != nil {
		return e
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return fmt.Errorf("%s: %s", path, r.Status)
	}
	return json.NewDecoder(r.Body).Decode(v)
}
func main() {
	crash := flag.Bool("crash", false, "kill one demo worker after a committed checkpoint")
	once := flag.Bool("once", false, "exit after verification")
	addr := flag.String("http", "127.0.0.1:8080", "local dashboard address")
	child := flag.String("child", "", "internal worker ID")
	coord := flag.String("control", "", "internal coordinator address")
	dir := flag.String("data", "", "internal worker storage")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if *child != "" {
		go func() { _, _ = io.Copy(io.Discard, os.Stdin); stop() }()
		w := worker.New(worker.Config{ID: *child, ListenAddr: "127.0.0.1:0", CoordinatorAddr: *coord, DataDir: *dir, Slots: 12, HeartbeatInterval: 250 * time.Millisecond, QueueCfg: transport.QueueConfig{MaxRecords: 64, MaxBytes: 4 << 20}})
		if e := w.Run(ctx); e != nil {
			log.Fatal(e)
		}
		return
	}
	if e := run(ctx, *addr, *crash, *once); e != nil && ctx.Err() == nil {
		log.Fatal(e)
	}
}
func run(parent context.Context, addr string, crash, once bool) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	if _, e := os.Stat("dashboard/dist/index.html"); e != nil {
		return fmt.Errorf("run from the StreamForge project root: %w", e)
	}
	if e := os.MkdirAll("data", 0755); e != nil {
		return e
	}
	dir, e := os.MkdirTemp("data", "demo-")
	if e != nil {
		return e
	}
	opts := source.DefaultGenerateOptions()
	opts.OutDir = filepath.Join(dir, "fixtures")
	opts.Partitions = 3
	opts.Orders = 2400
	opts.Payments = 2400
	opts.EventIntervalMs = 250
	if _, e = source.GenerateOrdersPayments(opts); e != nil {
		return e
	}
	raw, e := os.ReadFile("examples/recovery.yaml")
	if e != nil {
		return e
	}
	raw = bytes.ReplaceAll(raw, []byte("data/fixtures"), []byte(filepath.ToSlash(opts.OutDir)))
	// Provide ready-to-submit jobs that refer to this run's isolated fixtures.
	for _, name := range []string{"orders.yaml", "payments.yaml"} {
		template, err := os.ReadFile(filepath.Join("examples", name))
		if err != nil {
			return err
		}
		body := bytes.ReplaceAll(template, []byte("data/fixtures"), []byte(filepath.ToSlash(opts.OutDir)))
		if err = os.WriteFile(filepath.Join(dir, name), body, 0644); err != nil {
			return err
		}
	}
	spec, e := graph.Parse(raw)
	if e != nil {
		return e
	}
	expected := filepath.Join(dir, "expected.jsonl")
	n, e := oracle.WriteExpected(spec, expected)
	if e != nil {
		return e
	}
	if n == 0 {
		return fmt.Errorf("empty reference output")
	}
	svc, e := coordinator.New(coordinator.Config{DataDir: dir, HTTPAddr: addr, GRPCAddr: "127.0.0.1:0", DashboardDir: "dashboard/dist", HeartbeatTimeout: 5 * time.Second, Version: "demo"})
	if e != nil {
		return e
	}
	defer func() { cancel(); svc.Close() }()
	if e = svc.Start(ctx); e != nil {
		return e
	}
	url := "http://" + svc.HTTPAddr()
	log.Printf("Dashboard %s | Data %s | Fixture path %s", url, dir, filepath.ToSlash(opts.OutDir))
	exe, e := os.Executable()
	if e != nil {
		return e
	}
	var children []*exec.Cmd
	var pipes []io.WriteCloser
	defer func() {
		for _, p := range pipes {
			p.Close()
		}
		cancel()
		for _, p := range children {
			_ = p.Wait()
		}
	}()
	for i := 1; i <= 3; i++ {
		c := exec.CommandContext(ctx, exe, "-child", fmt.Sprintf("worker-%d", i), "-control", svc.GRPCAddr(), "-data", dir)
		c.Stdout = os.Stdout
		c.Stderr = os.Stderr
		pipe, err := c.StdinPipe()
		if err != nil {
			return err
		}
		pipes = append(pipes, pipe)
		if e = c.Start(); e != nil {
			return e
		}
		children = append(children, c)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		var view coordinator.Overview
		if e = get(url+"/api/v1/overview", &view); e != nil {
			return e
		}
		if view.WorkersActive == 3 {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("workers did not register")
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, e = svc.SubmitJobSpec(raw); e != nil {
		return e
	}
	killed := false
	deadline = time.Now().Add(3 * time.Minute)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var j coordinator.JobDetail
		if e = get(url+"/api/v1/jobs/"+spec.Job, &j); e != nil {
			return e
		}
		if j.State == "FAILED" || j.State == "CANCELLED" {
			return fmt.Errorf("%s: %s", j.State, j.Error)
		}
		if j.State == "FINISHED" {
			if crash && (!killed || j.Attempt < 2) {
				return fmt.Errorf("recovery was not exercised")
			}
			stats, err := sink.VerifyCommitted(checkpoint.NewStore(dir), spec.Job, j.GraphHash, expected)
			if err != nil {
				return err
			}
			b, _ := json.MarshalIndent(stats, "", "  ")
			if e = os.WriteFile(filepath.Join(dir, "verification.json"), b, 0644); e != nil {
				return e
			}
			if !stats.Passed || stats.ActualRows != n {
				return fmt.Errorf("verification failed: %s", b)
			}
			log.Printf("VERIFIED %d rows | attempt %d | checkpoint %d | %s", n, j.Attempt, j.LastCommittedCheckpoint, url)
			if !once {
				log.Print("Press Ctrl+C to stop")
				<-ctx.Done()
			}
			return nil
		}
		if crash && !killed && j.LastCommittedCheckpoint > 0 && j.State == "RUNNING" && !j.FinalCommitted {
			for _, task := range j.Tasks {
				if strings.EqualFold(task.WorkerID, "worker-2") {
					if e = children[1].Process.Kill(); e != nil {
						return e
					}
					killed = true
					log.Printf("Killed demo worker-2 after checkpoint %d", j.LastCommittedCheckpoint)
					break
				}
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("demo timeout in %s", j.State)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
