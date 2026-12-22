package coordinator

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/streamforge/streamforge/internal/graph"
	"github.com/streamforge/streamforge/internal/store"
)

// SubmitJobSpec parses, validates and registers a job in VALIDATED state.
func (s *Service) SubmitJobSpec(data []byte) (*jobRuntime, error) {
	spec, err := graph.Parse(data)
	if err != nil {
		return nil, err
	}
	norm := spec.Normalize()
	if err := graph.Validate(norm); err != nil {
		return nil, err
	}
	plan, err := graph.BuildPlan(norm)
	if err != nil {
		return nil, err
	}
	for _, src := range norm.Sources {
		for p := 0; p < src.Partitions; p++ {
			path := filepath.Join(src.Path, fmt.Sprintf("%s-%d.jsonl", src.Prefix, p))
			info, statErr := os.Stat(path)
			if statErr != nil || info.IsDir() {
				return nil, fmt.Errorf("source %s partition file missing or unreadable: %s", src.ID, path)
			}
		}
	}
	specYAML, err := graph.MarshalYAML(norm)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.jobs[norm.Job]; exists {
		return nil, fmt.Errorf("job %q already exists", norm.Job)
	}
	j := &jobRuntime{
		id: norm.Job, spec: norm, plan: plan, graphHash: plan.GraphHash, specJSON: string(specYAML),
		state: StateValidated, createdAt: now, updatedAt: now, lastCkptAt: now, nextCP: 1,
		expected: plan.ExpectedKinds(), placements: map[string]string{},
	}
	j.resetAttemptTracking()
	if err := s.db.CreateJob(store.Job{
		ID: j.id, Name: norm.Job, SpecJSON: j.specJSON, GraphHash: j.graphHash, State: StateValidated,
		Attempt: 0, Parallelism: norm.Parallelism, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		return nil, err
	}
	s.jobs[j.id] = j
	log.Printf("coordinator: job %s submitted (parallelism %d, tasks %d, graph %.12s)", j.id, norm.Parallelism, len(plan.Tasks), j.graphHash)
	return j, nil
}

// TriggerCheckpointAPI starts a manual checkpoint for a RUNNING job.
func (s *Service) TriggerCheckpointAPI(jobID string) (uint64, error) {
	now := time.Now()
	s.mu.Lock()
	job, ok := s.jobs[jobID]
	if !ok {
		s.mu.Unlock()
		return 0, fmt.Errorf("job %s not found", jobID)
	}
	if job.state != StateRunning {
		current := job.state
		s.mu.Unlock()
		return 0, fmt.Errorf("job %s is not running (state %s)", jobID, current)
	}
	if job.active != nil {
		current := job.active.id
		s.mu.Unlock()
		return 0, fmt.Errorf("checkpoint %d already in progress", current)
	}
	act, started := s.beginCheckpointLocked(job, "manual", false, now)
	id := job.activeCheckpointID()
	s.mu.Unlock()
	if !started {
		return 0, fmt.Errorf("checkpoint could not be started")
	}
	go s.executeAction(act)
	return id, nil
}

// beginCheckpointLocked allocates a checkpoint ID, marks it in flight and builds the
// trigger action for every worker hosting a source task.
func (s *Service) beginCheckpointLocked(job *jobRuntime, trigger string, final bool, now time.Time) (action, bool) {
	if job.state != StateRunning || job.active != nil {
		return action{}, false
	}
	id := job.nextCP
	job.nextCP++
	job.active = &cpInFlight{id: id, final: final, trigger: trigger, startedAt: now}
	job.state = StateCheckpointing
	_ = s.db.InsertCheckpoint(store.CheckpointRecord{
		JobID: job.id, CheckpointID: id, Attempt: job.attempt, Status: "IN_PROGRESS", Trigger: trigger, StartedAt: now,
	})
	_ = s.db.UpdateJobRuntime(job.id, StateCheckpointing, job.attempt, id, job.allExhausted, job.errMsg, nil)
	byWorker := map[string]*triggerTarget{}
	for _, tid := range job.sourceTasks() {
		wid := job.placements[tid]
		addr := ""
		if w, ok := s.workers[wid]; ok {
			addr = w.Address
		}
		tt := byWorker[wid]
		if tt == nil {
			tt = &triggerTarget{workerID: wid, address: addr}
			byWorker[wid] = tt
		}
		tt.tasks = append(tt.tasks, tid)
	}
	wids := make([]string, 0, len(byWorker))
	for wid := range byWorker {
		wids = append(wids, wid)
	}
	sort.Strings(wids)
	act := action{kind: "trigger", jobID: job.id, attempt: job.attempt, cpID: id, final: final}
	for _, wid := range wids {
		act.targets = append(act.targets, *byWorker[wid])
	}
	return act, true
}
