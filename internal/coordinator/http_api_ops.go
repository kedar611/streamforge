package coordinator

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/streamforge/streamforge/internal/sink"
	"github.com/streamforge/streamforge/internal/store"
)

func (s *Service) handleGetCheckpoints(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.jobExists(id) {
		writeErr(w, http.StatusNotFound, fmt.Errorf("job %s not found", id))
		return
	}
	list, err := s.db.ListCheckpoints(id)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if list == nil {
		list = []store.CheckpointRecord{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"job_id": id, "checkpoints": list})
}

func (s *Service) handleGetRecoveries(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.jobExists(id) {
		writeErr(w, http.StatusNotFound, fmt.Errorf("job %s not found", id))
		return
	}
	list, err := s.db.ListRecoveries(id)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if list == nil {
		list = []store.RecoveryEvent{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"job_id": id, "recoveries": list})
}

func (s *Service) handleGetMetrics(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !s.jobExists(id) {
		writeErr(w, http.StatusNotFound, fmt.Errorf("job %s not found", id))
		return
	}
	limit := 120
	if l, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && l > 0 && l <= 2000 {
		limit = l
	}
	samples, err := s.db.ListMetricsSamples(id, limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if samples == nil {
		samples = []store.MetricsSample{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"job_id": id, "samples": samples,
		"event_time": s.buildEventTimeHealth(id),
		"tasks":      s.buildTaskViews(id),
	})
}

func (s *Service) handleGetResults(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	graphHash, ok := s.jobGraphHash(id)
	if !ok {
		writeErr(w, http.StatusNotFound, fmt.Errorf("job %s not found", id))
		return
	}
	kind := r.URL.Query().Get("kind")
	if kind == "" {
		kind = "main"
	}
	limit := 100
	if l, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil {
		if l < 1 || l > 2000 {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("limit must be 1 to 2000"))
			return
		}
		limit = l
	}
	if kind != "main" && kind != "late" && kind != "reject" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("unknown result kind"))
		return
	}
	res, err := sink.ReadCommitted(s.ckpt, id, graphHash, kind, limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Service) handleTriggerCheckpoint(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	cp, err := s.TriggerCheckpointAPI(id)
	if err != nil {
		status := http.StatusConflict
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		writeErr(w, status, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"job_id": id, "checkpoint_id": cp, "status": "triggered"})
}

func (s *Service) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.CancelJob(id); err != nil {
		status := http.StatusConflict
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		writeErr(w, status, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job_id": id, "cancelled": true})
}

func (s *Service) handleWorkers(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"workers": s.buildWorkers()})
}

func (s *Service) handleOverview(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.buildOverview())
}
