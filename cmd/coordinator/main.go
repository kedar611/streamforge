// Command coordinator runs the StreamForge control plane: gRPC control service, REST API,
// Prometheus metrics and the optional dashboard.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/streamforge/streamforge/internal/coordinator"
)

func main() {
	dataDir := flag.String("data-dir", envOr("SF_DATA_DIR", "data"), "shared durable data directory (checkpoints, commits, SQLite metadata DB)")
	grpcAddr := flag.String("grpc", envOr("SF_GRPC_ADDR", ":7070"), "gRPC control listen address")
	httpAddr := flag.String("http", envOr("SF_HTTP_ADDR", ":8080"), "HTTP REST/metrics/dashboard listen address")
	dashboardDir := flag.String("dashboard", envOr("SF_DASHBOARD_DIR", "dashboard/dist"), "built dashboard directory (optional)")
	hbTimeout := flag.Duration("heartbeat-timeout", 5*time.Second, "worker heartbeat timeout before marking a worker dead")
	flag.Parse()

	cfg := coordinator.Config{
		DataDir: *dataDir, GRPCAddr: *grpcAddr, HTTPAddr: *httpAddr,
		DashboardDir: *dashboardDir, HeartbeatTimeout: *hbTimeout, Version: "0.1.0",
	}
	svc, err := coordinator.New(cfg)
	if err != nil {
		log.Fatalf("coordinator: init failed: %v", err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := svc.Start(ctx); err != nil {
		log.Fatalf("coordinator: start failed: %v", err)
	}
	log.Printf("coordinator ready: HTTP http://localhost%s  gRPC %s  (data: %s)", *httpAddr, *grpcAddr, *dataDir)
	<-ctx.Done()
	log.Printf("coordinator: shutting down")
	svc.Close()
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
