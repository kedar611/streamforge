package coordinator

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

func (s *Service) handlePrometheus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.registry.WritePrometheus(w)
	fmt.Fprintln(w, "# live coordinator state")
	s.mu.Lock()
	defer s.mu.Unlock()
	activeWorkers := 0
	for _, wk := range s.workers {
		if wk.Status == workerActive {
			activeWorkers++
		}
	}
	fmt.Fprintf(w, "streamforge_workers_active %d\n", activeWorkers)
	for _, job := range s.jobs {
		fmt.Fprintf(w, "streamforge_job_attempt{job=%q} %d\n", job.id, job.attempt)
		fmt.Fprintf(w, "streamforge_job_committed_checkpoint{job=%q} %d\n", job.id, job.lastCommitted)
		fmt.Fprintf(w, "streamforge_job_committed_records{job=%q} %d\n", job.id, job.committedRecs)
		var read, processed, out, lateAcc, lateRej, rejected, queueRec, queueBytes, stateBytes int64
		for _, snap := range job.taskMetrics {
			if snap == nil {
				continue
			}
			read += snap.EventsRead
			processed += snap.EventsProcessed
			out += snap.EventsOut
			lateAcc += snap.LateAccepted
			lateRej += snap.LateRejected
			rejected += snap.Rejected
			stateBytes += snap.StateBytes
			var taskQueueRec, taskQueueBytes int64
			for _, ch := range snap.Channels {
				taskQueueRec += int64(ch.Records)
				taskQueueBytes += ch.Bytes
			}
			queueRec += taskQueueRec
			queueBytes += taskQueueBytes
			fmt.Fprintf(w, "streamforge_task_queue_records{job=%q,task=%q} %d\n", job.id, snap.TaskID, taskQueueRec)
			fmt.Fprintf(w, "streamforge_task_queue_bytes{job=%q,task=%q} %d\n", job.id, snap.TaskID, taskQueueBytes)
			fmt.Fprintf(w, "streamforge_task_watermark_ms{job=%q,task=%q} %d\n", job.id, snap.TaskID, snap.Watermark)
		}
		fmt.Fprintf(w, "streamforge_job_events_read_total{job=%q} %d\n", job.id, read)
		fmt.Fprintf(w, "streamforge_job_events_processed_total{job=%q} %d\n", job.id, processed)
		fmt.Fprintf(w, "streamforge_job_events_out_total{job=%q} %d\n", job.id, out)
		fmt.Fprintf(w, "streamforge_job_late_accepted_total{job=%q} %d\n", job.id, lateAcc)
		fmt.Fprintf(w, "streamforge_job_late_rejected_total{job=%q} %d\n", job.id, lateRej)
		fmt.Fprintf(w, "streamforge_job_rejected_total{job=%q} %d\n", job.id, rejected)
		fmt.Fprintf(w, "streamforge_job_queue_records{job=%q} %d\n", job.id, queueRec)
		fmt.Fprintf(w, "streamforge_job_queue_bytes{job=%q} %d\n", job.id, queueBytes)
		fmt.Fprintf(w, "streamforge_job_state_bytes{job=%q} %d\n", job.id, stateBytes)
	}
}

// handleDashboard serves the static dashboard (SPA fallback to index.html).
func (s *Service) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/metrics" {
		writeErr(w, http.StatusNotFound, fmt.Errorf("not found"))
		return
	}
	if s.cfg.DashboardDir == "" {
		writeJSON(w, http.StatusOK, map[string]string{"service": "streamforge-coordinator", "message": "dashboard not configured; see /api/v1/overview"})
		return
	}
	clean := filepath.Clean(strings.TrimPrefix(r.URL.Path, "/"))
	if clean == "." || clean == string(filepath.Separator) {
		clean = "index.html"
	}
	base := filepath.Clean(s.cfg.DashboardDir)
	full := filepath.Join(base, clean)
	if filepath.IsLocal(clean) {
		if info, err := os.Stat(full); err == nil && !info.IsDir() {
			http.ServeFile(w, r, full)
			return
		}
	}
	index := filepath.Join(base, "index.html")
	if _, err := os.Stat(index); err != nil {
		writeJSON(w, http.StatusOK, map[string]string{"service": "streamforge-coordinator", "message": "dashboard build not found"})
		return
	}
	http.ServeFile(w, r, index)
}
