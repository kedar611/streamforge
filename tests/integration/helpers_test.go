package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/streamforge/streamforge/internal/coordinator"
	"github.com/streamforge/streamforge/internal/source"
	"github.com/streamforge/streamforge/internal/transport"
	"github.com/streamforge/streamforge/internal/worker"
)

type testCluster struct {
	t          *testing.T
	dir        string
	dataDir    string
	svc        *coordinator.Service
	ctx        context.Context
	cancel     context.CancelFunc
	grpcAddr   string
	httpURL    string
	workerStop map[string]context.CancelFunc
	workerDone map[string]chan error
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func newCluster(t *testing.T, workers, slots int, heartbeatTimeout time.Duration) *testCluster {
	t.Helper()
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	svc, err := coordinator.New(coordinator.Config{
		DataDir: dataDir, GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0",
		HeartbeatTimeout: heartbeatTimeout, Version: "test",
	})
	if err != nil {
		t.Fatalf("coordinator.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := svc.Start(ctx); err != nil {
		t.Fatalf("coordinator.Start: %v", err)
	}
	c := &testCluster{
		t: t, dir: dir, dataDir: dataDir, svc: svc, ctx: ctx, cancel: cancel,
		grpcAddr: svc.GRPCAddr(), httpURL: "http://" + svc.HTTPAddr(),
		workerStop: map[string]context.CancelFunc{}, workerDone: map[string]chan error{},
	}
	t.Cleanup(func() {
		for id, stop := range c.workerStop {
			stop()
			<-c.workerDone[id]
		}
		cancel()
		svc.Close()
	})
	for i := 1; i <= workers; i++ {
		c.startWorker(fmt.Sprintf("worker-%d", i), slots)
	}
	c.waitFor(fmt.Sprintf("%d workers ACTIVE", workers), 10*time.Second, func() bool {
		return c.activeWorkerCount() >= workers
	})
	return c
}

func (c *testCluster) startWorker(id string, slots int) {
	c.t.Helper()
	addr := freeAddr(c.t)
	wctx, wcancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	w := worker.New(worker.Config{
		ID: id, ListenAddr: addr, AdvertiseAddr: addr, CoordinatorAddr: c.grpcAddr,
		DataDir: c.dataDir, Slots: slots, HeartbeatInterval: 250 * time.Millisecond,
		QueueCfg: transport.QueueConfig{MaxRecords: 64, MaxBytes: 1 << 20}, Version: "test",
	})
	go func() { done <- w.Run(wctx) }()
	c.workerStop[id] = wcancel
	c.workerDone[id] = done
}

// killWorker abruptly stops a worker (fences streams and stops heartbeats).
func (c *testCluster) killWorker(id string) {
	c.t.Helper()
	stop, ok := c.workerStop[id]
	if !ok {
		c.t.Fatalf("worker %s not running", id)
	}
	stop()
	select {
	case <-c.workerDone[id]:
	case <-time.After(5 * time.Second):
		c.t.Fatalf("worker %s did not stop", id)
	}
	delete(c.workerStop, id)
}

func (c *testCluster) generateOrders(orders, partitions int, payments bool) {
	c.t.Helper()
	opts := source.DefaultGenerateOptions()
	opts.OutDir = filepath.Join(c.dir, "fixtures")
	opts.Orders = orders
	opts.Partitions = partitions
	opts.EventIntervalMs = 250
	if payments {
		opts.Payments = orders
	}
	if _, err := source.GenerateOrdersPayments(opts); err != nil {
		c.t.Fatalf("generate fixtures: %v", err)
	}
}

func (c *testCluster) fixtureDir() string { return filepath.Join(c.dir, "fixtures") }

func (c *testCluster) httpDo(method, path string, body []byte) ([]byte, int, error) {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, c.httpURL+path, rdr)
	if err != nil {
		return nil, 0, err
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return data, resp.StatusCode, err
}

func (c *testCluster) submit(yamlSpec string) error {
	_, status, err := c.httpDo("POST", "/api/v1/jobs", []byte(yamlSpec))
	if err != nil {
		return err
	}
	if status != http.StatusCreated {
		return fmt.Errorf("submit returned HTTP %d", status)
	}
	return nil
}

func (c *testCluster) activeWorkerCount() int {
	data, _, err := c.httpDo("GET", "/api/v1/workers", nil)
	if err != nil {
		return 0
	}
	var resp struct {
		Workers []struct {
			Status string `json:"status"`
		} `json:"workers"`
	}
	if json.Unmarshal(data, &resp) != nil {
		return 0
	}
	n := 0
	for _, w := range resp.Workers {
		if w.Status == "ACTIVE" {
			n++
		}
	}
	return n
}

func (c *testCluster) jobState(id string) string {
	data, _, err := c.httpDo("GET", "/api/v1/jobs/"+id, nil)
	if err != nil {
		return ""
	}
	var resp struct {
		State string `json:"state"`
	}
	_ = json.Unmarshal(data, &resp)
	return resp.State
}

func (c *testCluster) waitJobState(id string, want ...string) {
	c.t.Helper()
	c.waitFor(fmt.Sprintf("job %s state in %v", id, want), 40*time.Second, func() bool {
		st := c.jobState(id)
		for _, w := range want {
			if st == w {
				return true
			}
		}
		return false
	})
}

func (c *testCluster) waitFor(desc string, timeout time.Duration, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for %s", desc)
}

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}
