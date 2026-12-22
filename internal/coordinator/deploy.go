package coordinator

import (
	"log"
	"sort"
	"time"

	"github.com/streamforge/streamforge/internal/store"
)

// scheduleDeployLocked assigns every task to an ACTIVE worker with free capacity,
// persists the assignment and returns a deploy action to execute outside the lock.
func (s *Service) scheduleDeployLocked(job *jobRuntime, attempt uint64, reason string, now time.Time) (action, bool) {
	if job.deploying || job.plan == nil {
		return action{}, false
	}
	var active []*workerState
	for _, w := range s.workers {
		if w.Status == workerActive && now.Sub(w.LastHB) <= s.cfg.HeartbeatTimeout {
			active = append(active, w)
		}
	}
	sort.Slice(active, func(i, j int) bool { return active[i].ID < active[j].ID })
	if len(active) == 0 {
		return action{}, false
	}
	load := map[string]int{}
	for _, other := range s.jobs {
		if other.id == job.id || other.terminal() {
			continue
		}
		for _, wid := range other.placements {
			load[wid]++
		}
	}
	placements := map[string]string{}
	assignments := make([]store.TaskAssignment, 0, len(job.plan.Tasks))
	for _, t := range job.plan.Tasks {
		var best *workerState
		bestScore := int(^uint(0) >> 1)
		for _, w := range active {
			if load[w.ID] >= w.Slots {
				continue
			}
			score := load[w.ID] * 1000 / w.Slots
			if best == nil || score < bestScore || (score == bestScore && w.ID < best.ID) {
				best = w
				bestScore = score
			}
		}
		if best == nil {
			return action{}, false // insufficient capacity: wait for workers
		}
		load[best.ID]++
		placements[t.ID] = best.ID
		assignments = append(assignments, store.TaskAssignment{
			JobID: job.id, Attempt: attempt, TaskID: t.ID, NodeID: t.NodeID, TaskKind: t.Kind,
			WorkerID: best.ID, TaskIndex: t.Index,
		})
	}
	job.placements = placements
	job.deploying = true
	job.state = StateDeploying
	job.attempt = attempt
	job.errMsg = ""
	job.resetAttemptTracking()
	job.lastCkptAt = now
	_ = s.db.ReplaceAssignments(job.id, attempt, assignments)
	_ = s.db.UpsertAttempt(store.Attempt{JobID: job.id, Attempt: attempt, State: StateDeploying})
	_ = s.db.UpdateJobRuntime(job.id, StateDeploying, attempt, 0, false, "", nil)
	log.Printf("coordinator: deploying job %s attempt %d (%s) across %d worker(s), %d tasks",
		job.id, attempt, reason, len(uniqueWorkers(placements)), len(placements))
	return action{kind: "deploy", jobID: job.id, attempt: attempt}, true
}
