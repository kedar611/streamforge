package coordinator

import (
	"sort"
	"time"

	"github.com/streamforge/streamforge/internal/runtime"
)

// WorkerView is the worker-card payload for the dashboard.
type WorkerView struct {
	ID              string    `json:"id"`
	Address         string    `json:"address"`
	Status          string    `json:"status"`
	Slots           int       `json:"slots"`
	SlotsUsed       int       `json:"slots_used"`
	RegisteredAt    time.Time `json:"registered_at"`
	LastHeartbeatAt time.Time `json:"last_heartbeat_at"`
	HeartbeatAgeMs  int64     `json:"heartbeat_age_ms"`
	Tasks           []string  `json:"tasks"`
}

// Overview is the dashboard top-level summary.
type Overview struct {
	JobsByState        map[string]int `json:"jobs_by_state"`
	JobsTotal          int            `json:"jobs_total"`
	WorkersTotal       int            `json:"workers_total"`
	WorkersActive      int            `json:"workers_active"`
	CommittedRecords   int64          `json:"committed_records"`
	ActiveCheckpoints  int            `json:"active_checkpoints"`
	RecoveriesRecorded int            `json:"recoveries_recorded"`
	JobIDs             []string       `json:"job_ids"`
}

func (s *Service) buildWorkers() []WorkerView {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	used := map[string][]string{}
	for _, j := range s.jobs {
		if j.terminal() {
			continue
		}
		for tid, wid := range j.placements {
			used[wid] = append(used[wid], tid)
		}
	}
	out := make([]WorkerView, 0, len(s.workers))
	for _, w := range s.workers {
		tasks := used[w.ID]
		sort.Strings(tasks)
		out = append(out, WorkerView{
			ID: w.ID, Address: w.Address, Status: w.Status, Slots: w.Slots,
			SlotsUsed: len(tasks), RegisteredAt: w.RegisteredAt, LastHeartbeatAt: w.LastHB,
			HeartbeatAgeMs: now.Sub(w.LastHB).Milliseconds(), Tasks: tasks,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *Service) buildOverview() Overview {
	s.mu.Lock()
	defer s.mu.Unlock()
	ov := Overview{JobsByState: map[string]int{}, JobIDs: []string{}}
	for _, j := range s.jobs {
		ov.JobsByState[j.state]++
		ov.JobsTotal++
		ov.CommittedRecords += j.committedRecs
		ov.RecoveriesRecorded += j.retryCount
		if j.active != nil {
			ov.ActiveCheckpoints++
		}
		ov.JobIDs = append(ov.JobIDs, j.id)
	}
	sort.Strings(ov.JobIDs)
	for _, w := range s.workers {
		ov.WorkersTotal++
		if w.Status == workerActive {
			ov.WorkersActive++
		}
	}
	return ov
}

// Compile-time reference to runtime package used by views.
var _ = runtime.StatusDone
