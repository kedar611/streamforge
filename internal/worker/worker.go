// Package worker implements the task execution service process (Blueprint Page 13).
package worker

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/runtime"
	"github.com/streamforge/streamforge/internal/transport"
)

// Config configures a worker process.
type Config struct {
	ID                string
	ListenAddr        string
	AdvertiseAddr     string
	CoordinatorAddr   string
	DataDir           string
	Slots             int
	HeartbeatInterval time.Duration
	QueueCfg          transport.QueueConfig
	Version           string
}

// Worker serves WorkerService and DataChannelService, registers with the coordinator,
// and sends heartbeats carrying task metrics.
type Worker struct {
	cfg   Config
	exec  *runtime.Executor
	serve *grpc.Server
	conn  *grpc.ClientConn

	mu         sync.Mutex
	coord      pb.CoordinatorServiceClient
	registered bool
}

// New constructs a worker with its own task executor.
func New(cfg Config) *Worker {
	if cfg.Slots <= 0 {
		cfg.Slots = 8
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = time.Second
	}
	if cfg.Version == "" {
		cfg.Version = "0.1.0"
	}
	w := &Worker{cfg: cfg}
	w.exec = runtime.NewExecutor(cfg.ID, cfg.DataDir, &hooks{w: w}, cfg.QueueCfg)
	return w
}

// Run starts the gRPC server, registers with the coordinator and heartbeats until ctx ends.
func (w *Worker) Run(ctx context.Context) error {
	lis, err := net.Listen("tcp", w.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("worker listen %s: %w", w.cfg.ListenAddr, err)
	}
	if w.cfg.AdvertiseAddr == "" {
		w.cfg.AdvertiseAddr = lis.Addr().String()
	}
	w.serve = grpc.NewServer()
	pb.RegisterWorkerServiceServer(w.serve, &workerService{w: w})
	pb.RegisterDataChannelServiceServer(w.serve, &channelService{w: w})

	conn, err := grpc.NewClient(w.cfg.CoordinatorAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		lis.Close()
		return fmt.Errorf("dial coordinator %s: %w", w.cfg.CoordinatorAddr, err)
	}
	w.conn = conn
	w.mu.Lock()
	w.coord = pb.NewCoordinatorServiceClient(conn)
	w.mu.Unlock()

	serveErr := make(chan error, 1)
	go func() { serveErr <- w.serve.Serve(lis) }()
	log.Printf("worker %s listening on %s (advertise %s, coordinator %s, slots %d)",
		w.cfg.ID, lis.Addr().String(), w.cfg.AdvertiseAddr, w.cfg.CoordinatorAddr, w.cfg.Slots)

	w.registerUntilReady(ctx)
	go w.heartbeatLoop(ctx)

	select {
	case <-ctx.Done():
		// Stop (not GracefulStop): abruptly terminate data/control streams like a crashed
		// worker process so the coordinator's heartbeat failure detection is exercised.
		w.serve.Stop()
		w.exec.Close()
		_ = conn.Close()
		return nil
	case err := <-serveErr:
		w.exec.Close()
		_ = conn.Close()
		return err
	}
}

func (w *Worker) coordinator() pb.CoordinatorServiceClient {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.coord
}
