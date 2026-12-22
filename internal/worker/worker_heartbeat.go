package worker

import (
	"context"
	"encoding/json"
	"log"
	"time"

	pb "github.com/streamforge/streamforge/api/gen/streamforge/v1"
)

func (w *Worker) registerUntilReady(ctx context.Context) {
	for attempt := 0; attempt < 60; attempt++ {
		if ctx.Err() != nil {
			return
		}
		if w.register(ctx) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (w *Worker) register(ctx context.Context) bool {
	c := w.coordinator()
	if c == nil {
		return false
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resp, err := c.RegisterWorker(cctx, &pb.RegisterWorkerRequest{
		WorkerId: w.cfg.ID, Address: w.cfg.AdvertiseAddr, Slots: int32(w.cfg.Slots), Version: w.cfg.Version,
	})
	if err != nil {
		return false
	}
	w.mu.Lock()
	w.registered = true
	w.mu.Unlock()
	log.Printf("worker %s registered with coordinator (heartbeat %dms)", w.cfg.ID, resp.HeartbeatIntervalMs)
	return true
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	interval := w.cfg.HeartbeatInterval
	if interval < 200*time.Millisecond {
		interval = 200 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.sendHeartbeat(ctx)
		}
	}
}

func (w *Worker) sendHeartbeat(ctx context.Context) {
	c := w.coordinator()
	if c == nil {
		return
	}
	w.mu.Lock()
	registered := w.registered
	w.mu.Unlock()
	if !registered {
		w.register(ctx)
		return
	}
	req := &pb.HeartbeatRequest{WorkerId: w.cfg.ID}
	for _, snap := range w.exec.TaskSnapshots() {
		b, err := json.Marshal(snap)
		if err != nil {
			continue
		}
		req.Tasks = append(req.Tasks, &pb.WorkerTaskMetrics{
			JobId: snap.JobID, Attempt: snap.Attempt, TaskId: snap.TaskID, MetricsJson: string(b),
		})
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	resp, err := c.Heartbeat(cctx, req)
	cancel()
	if err != nil || resp == nil || !resp.Ok {
		// Coordinator may have restarted or lost our registration: re-register.
		w.mu.Lock()
		w.registered = false
		w.mu.Unlock()
		w.register(ctx)
	}
}

// hooks forwards executor callbacks to the coordinator control plane.
type hooks struct {
	w *Worker
}

func (h *hooks) AckCheckpoint(ack *pb.CheckpointAck) {
	c := h.w.coordinator()
	if c == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := c.AckCheckpoint(ctx, ack)
	if err != nil {
		log.Printf("worker %s: checkpoint ack failed job %s cp %d task %s: %v", h.w.cfg.ID, ack.JobId, ack.CheckpointId, ack.TaskId, err)
		return
	}
	if resp != nil && !resp.Ok {
		log.Printf("worker %s: checkpoint ack rejected job %s cp %d task %s: %s", h.w.cfg.ID, ack.JobId, ack.CheckpointId, ack.TaskId, resp.Message)
	}
}

func (h *hooks) ReportStatus(jobID string, attempt uint64, taskID, status, errMsg string) {
	c := h.w.coordinator()
	if c == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.ReportTaskStatus(ctx, &pb.TaskStatusReport{
		JobId: jobID, Attempt: attempt, TaskId: taskID, Status: status, Error: errMsg,
	}); err != nil {
		log.Printf("worker %s: report status failed job %s task %s: %v", h.w.cfg.ID, jobID, taskID, err)
	}
}
