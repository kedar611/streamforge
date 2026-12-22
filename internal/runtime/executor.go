package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/transport"
)

// Executor owns task instances on one worker process (or the local in-process runner).
type Executor struct {
	workerID string
	dataDir  string
	hooks    Hooks
	queueCfg transport.QueueConfig

	mu     sync.Mutex
	jobs   map[string]*jobExecution
	connMu sync.Mutex
	conns  map[string]*grpc.ClientConn
	wg     sync.WaitGroup
}

type jobExecution struct {
	jobID       string
	attempt     uint64
	ctx         context.Context
	cancel      context.CancelFunc
	tasks       map[string]*taskInstance
	inputQueues map[string]*transport.LocalChannel
	started     bool
	stopping    atomic.Bool
}

func NewExecutor(workerID, dataDir string, hooks Hooks, queueCfg transport.QueueConfig) *Executor {
	if queueCfg.MaxRecords <= 0 && queueCfg.MaxBytes <= 0 {
		queueCfg = transport.DefaultQueueConfig()
	}
	return &Executor{
		workerID: workerID,
		dataDir:  dataDir,
		hooks:    hooks,
		queueCfg: queueCfg,
		jobs:     map[string]*jobExecution{},
		conns:    map[string]*grpc.ClientConn{},
	}
}

func (e *Executor) DataDir() string { return e.dataDir }

func (e *Executor) getClient(address string) (pb.DataChannelServiceClient, error) {
	if address == "" {
		return nil, errors.New("missing worker address for remote output")
	}
	e.connMu.Lock()
	conn, ok := e.conns[address]
	if !ok {
		var err error
		conn, err = grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			e.connMu.Unlock()
			return nil, fmt.Errorf("dial worker %s: %w", address, err)
		}
		e.conns[address] = conn
	}
	e.connMu.Unlock()
	return pb.NewDataChannelServiceClient(conn), nil
}

// GetInputQueue returns the receiver-side bounded queue for a remote channel.
// It enforces attempt fencing: stale attempts are rejected.
func (e *Executor) GetInputQueue(jobID string, attempt uint64, channelID string) (*transport.LocalChannel, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	je, ok := e.jobs[jobID]
	if !ok {
		return nil, fmt.Errorf("job %s is not running on worker %s", jobID, e.workerID)
	}
	if je.attempt != attempt {
		return nil, fmt.Errorf("stale attempt %d for job %s (current attempt %d)", attempt, jobID, je.attempt)
	}
	q, ok := je.inputQueues[channelID]
	if !ok {
		return nil, fmt.Errorf("unknown input channel %s for job %s attempt %d", channelID, jobID, attempt)
	}
	return q, nil
}

// Close stops every execution on this worker and waits for task goroutines to exit.
func (e *Executor) Close() {
	e.mu.Lock()
	jobs := make([]*jobExecution, 0, len(e.jobs))
	for id, je := range e.jobs {
		jobs = append(jobs, je)
		delete(e.jobs, id)
	}
	e.mu.Unlock()
	for _, je := range jobs {
		e.stopExecution(je)
	}
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
	e.connMu.Lock()
	for addr, conn := range e.conns {
		_ = conn.Close()
		delete(e.conns, addr)
	}
	e.connMu.Unlock()
}

// ActiveTaskCount returns the number of tasks that have not finished.
func (e *Executor) ActiveTaskCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, je := range e.jobs {
		for _, t := range je.tasks {
			st := t.getStatus()
			if st == StatusPrepared || st == StatusRunning {
				n++
			}
		}
	}
	return n
}

// TaskSnapshots returns runtime metrics for every task.
func (e *Executor) TaskSnapshots() []TaskSnapshot {
	e.mu.Lock()
	var tasks []*taskInstance
	for _, je := range e.jobs {
		for _, t := range je.tasks {
			tasks = append(tasks, t)
		}
	}
	e.mu.Unlock()
	out := make([]TaskSnapshot, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, t.snapshot())
	}
	return out
}
