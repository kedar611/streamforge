package coordinator

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func (s *Service) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": "streamforge-coordinator", "version": s.cfg.Version})
	})
	mux.HandleFunc("GET /api/v1/overview", s.handleOverview)
	mux.HandleFunc("GET /api/v1/workers", s.handleWorkers)
	mux.HandleFunc("POST /api/v1/jobs", s.handleSubmitJob)
	mux.HandleFunc("GET /api/v1/jobs", s.handleListJobs)
	mux.HandleFunc("GET /api/v1/jobs/{id}", s.handleGetJob)
	mux.HandleFunc("GET /api/v1/jobs/{id}/graph", s.handleGetGraph)
	mux.HandleFunc("GET /api/v1/jobs/{id}/checkpoints", s.handleGetCheckpoints)
	mux.HandleFunc("GET /api/v1/jobs/{id}/recoveries", s.handleGetRecoveries)
	mux.HandleFunc("GET /api/v1/jobs/{id}/metrics", s.handleGetMetrics)
	mux.HandleFunc("GET /api/v1/jobs/{id}/results", s.handleGetResults)
	mux.HandleFunc("POST /api/v1/jobs/{id}/checkpoint", s.handleTriggerCheckpoint)
	mux.HandleFunc("POST /api/v1/jobs/{id}/cancel", s.handleCancelJob)
	mux.HandleFunc("GET /metrics", s.handlePrometheus)
	mux.HandleFunc("/", s.handleDashboard)
	return mux
}

func (s *Service) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	j, err := s.SubmitJobSpec(body)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusCreated, s.buildJobDetail(j.id))
}

func (s *Service) handleListJobs(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"jobs": s.buildJobSummaries()})
}

func (s *Service) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	detail := s.buildJobDetail(id)
	if detail == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("job %s not found", id))
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Service) handleGetGraph(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	view := s.buildGraphView(id)
	if view == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("job %s not found", id))
		return
	}
	writeJSON(w, http.StatusOK, view)
}
