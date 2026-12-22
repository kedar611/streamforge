// Command worker runs a StreamForge worker process: task execution service, gRPC data
// channels, worker registration and heartbeats.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/streamforge/streamforge/internal/transport"
	"github.com/streamforge/streamforge/internal/worker"
)

func main() {
	id := flag.String("id", envOr("SF_WORKER_ID", "worker-1"), "unique worker ID")
	grpcAddr := flag.String("grpc", envOr("SF_WORKER_GRPC", ":9101"), "gRPC listen address")
	advertise := flag.String("advertise", envOr("SF_WORKER_ADVERTISE", ""), "advertised gRPC address (defaults to listen address)")
	coord := flag.String("coordinator", envOr("SF_COORDINATOR_GRPC", "localhost:7070"), "coordinator gRPC address")
	dataDir := flag.String("data-dir", envOr("SF_DATA_DIR", "data"), "shared durable data directory")
	slots := flag.Int("slots", 8, "task slots")
	heartbeat := flag.Duration("heartbeat", time.Second, "heartbeat interval")
	maxQueue := flag.Int("max-queue-records", 256, "bounded channel record limit")
	maxQueueBytes := flag.Int64("max-queue-bytes", 4<<20, "bounded channel byte limit")
	flag.Parse()

	adv := *advertise
	if adv == "" {
		adv = *grpcAddr
	}
	cfg := worker.Config{
		ID: *id, ListenAddr: *grpcAddr, AdvertiseAddr: adv,
		CoordinatorAddr: *coord, DataDir: *dataDir, Slots: *slots,
		HeartbeatInterval: *heartbeat,
		QueueCfg:          transport.QueueConfig{MaxRecords: *maxQueue, MaxBytes: *maxQueueBytes},
		Version:           "0.1.0",
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	w := worker.New(cfg)
	if err := w.Run(ctx); err != nil {
		log.Fatalf("worker %s: %v", *id, err)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
