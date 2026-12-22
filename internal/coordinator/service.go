package coordinator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/metrics"
	"github.com/streamforge/streamforge/internal/store"
)

// Service is the StreamForge coordinator.
type Service struct {
	cfg        Config
	db         *store.DB
	ckpt       *checkpoint.Store
	registry   *metrics.Registry
	grpcServer *grpc.Server
	grpcLis    net.Listener
	httpServer *http.Server
	httpLis    net.Listener
	closeOnce  sync.Once
	wg         sync.WaitGroup

	mu      sync.Mutex
	workers map[string]*workerState
	jobs    map[string]*jobRuntime

	connMu sync.Mutex
	conns  map[string]*grpc.ClientConn
}

// New opens the metadata DB and restores jobs/workers, marking stale workers dead and
// converting interrupted non-terminal jobs into recoverable attempts.
func New(cfg Config) (*Service, error) {
	if cfg.DataDir == "" {
		cfg.DataDir = "data"
	}
	if cfg.GRPCAddr == "" {
		cfg.GRPCAddr = ":7070"
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = ":8080"
	}
	if cfg.HeartbeatTimeout <= 0 {
		cfg.HeartbeatTimeout = 5 * time.Second
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	db, err := store.Open(cfg.DataDir + "/coordinator.db")
	if err != nil {
		return nil, err
	}
	s := &Service{
		cfg: cfg, db: db, ckpt: checkpoint.NewStore(cfg.DataDir), registry: metrics.NewRegistry(),
		workers: map[string]*workerState{}, jobs: map[string]*jobRuntime{}, conns: map[string]*grpc.ClientConn{},
	}
	if err := s.loadWorkers(); err != nil {
		db.Close()
		return nil, err
	}
	if err := s.loadJobs(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Start binds the gRPC and HTTP listeners, serves and starts the scheduler loop.
func (s *Service) Start(ctx context.Context) error {
	lis, err := net.Listen("tcp", s.cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("coordinator grpc listen %s: %w", s.cfg.GRPCAddr, err)
	}
	hlis, err := net.Listen("tcp", s.cfg.HTTPAddr)
	if err != nil {
		lis.Close()
		return fmt.Errorf("coordinator http listen %s: %w", s.cfg.HTTPAddr, err)
	}
	s.grpcLis = lis
	s.httpLis = hlis
	s.grpcServer = grpc.NewServer()
	pb.RegisterCoordinatorServiceServer(s.grpcServer, &controlServer{s: s})
	go func() { _ = s.grpcServer.Serve(lis) }()

	s.httpServer = &http.Server{Handler: s.httpHandler()}
	go func() {
		if err := s.httpServer.Serve(hlis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("coordinator http server: %v", err)
		}
	}()
	s.wg.Add(1)
	go s.schedulerLoop(ctx)
	log.Printf("coordinator: gRPC %s, HTTP %s, data dir %s", lis.Addr().String(), hlis.Addr().String(), s.cfg.DataDir)
	return nil
}

// GRPCAddr returns the bound gRPC listener address.
func (s *Service) GRPCAddr() string {
	if s.grpcLis == nil {
		return ""
	}
	return s.grpcLis.Addr().String()
}

// HTTPAddr returns the bound HTTP listener address.
func (s *Service) HTTPAddr() string {
	if s.httpLis == nil {
		return ""
	}
	return s.httpLis.Addr().String()
}

// Close shuts down servers, worker connections and the DB.
func (s *Service) Close() {
	s.closeOnce.Do(func() {
		if s.httpServer != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = s.httpServer.Shutdown(ctx)
			cancel()
		}
		if s.grpcServer != nil {
			s.grpcServer.GracefulStop()
		}
		s.connMu.Lock()
		for addr, conn := range s.conns {
			_ = conn.Close()
			delete(s.conns, addr)
		}
		s.connMu.Unlock()
		_ = s.db.Close()
	})
}

func (s *Service) workerClient(address string) (pb.WorkerServiceClient, error) {
	s.connMu.Lock()
	conn, ok := s.conns[address]
	if !ok {
		var err error
		conn, err = grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			s.connMu.Unlock()
			return nil, err
		}
		s.conns[address] = conn
	}
	s.connMu.Unlock()
	return pb.NewWorkerServiceClient(conn), nil
}
