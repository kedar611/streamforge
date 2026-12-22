package coordinator

import "github.com/streamforge/streamforge/internal/core"

func eventTimeHealthLocked(j *jobRuntime) EventTimeHealth {
	h := EventTimeHealth{SourceWatermarks: []TaskWatermark{}, MinWatermark: 0}
	haveMin := false
	if j.plan == nil {
		return h
	}
	for _, t := range j.plan.Tasks {
		snap := j.taskMetrics[t.ID]
		if snap == nil {
			continue
		}
		h.LateAccepted += snap.LateAccepted
		h.LateRejected += snap.LateRejected
		h.Rejected += snap.Rejected
		if snap.Watermark > core.NoWatermark && snap.Watermark != core.TerminalWatermark {
			if !haveMin || snap.Watermark < h.MinWatermark {
				h.MinWatermark = snap.Watermark
				haveMin = true
			}
		}
		if t.Kind == "source" || snap.TaskKind == "source" {
			h.SourceWatermarks = append(h.SourceWatermarks, TaskWatermark{
				TaskID: t.ID, WorkerID: j.placements[t.ID], OperatorType: t.OperatorType,
				Watermark: snap.Watermark, EventsRead: snap.EventsRead, EventsProcessed: snap.EventsProcessed,
			})
		}
	}
	return h
}

// buildJobSummaries returns summaries for all jobs sorted by creation time.
func (s *Service) buildJobSummaries() []JobSummary {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]JobSummary, 0, len(s.jobs))
	for _, j := range s.jobs {
		out = append(out, summaryOf(j))
	}
	for i := 1; i < len(out); i++ {
		for k := i; k > 0; k-- {
			a, b := out[k], out[k-1]
			if a.CreatedAt.After(b.CreatedAt) {
				break
			}
			if a.CreatedAt.Equal(b.CreatedAt) && a.ID >= b.ID {
				break
			}
			out[k], out[k-1] = out[k-1], out[k]
		}
	}
	return out
}

// buildJobDetail returns the full detail view for one job, or nil if unknown.
func (s *Service) buildJobDetail(id string) *JobDetail {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return nil
	}
	return &JobDetail{
		JobSummary: summaryOf(j), SpecYAML: j.specJSON,
		EventTime: eventTimeHealthLocked(j), Tasks: taskViewsLocked(j),
	}
}

// buildGraphView returns logical/physical graph plus live task metrics.
func (s *Service) buildGraphView(id string) *GraphView {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok || j.plan == nil {
		return nil
	}
	return &GraphView{
		JobID: j.id, GraphHash: j.graphHash, Parallelism: j.plan.Parallelism,
		Attempt: j.attempt, State: j.state, Nodes: j.plan.Nodes, Edges: j.plan.Edges, Tasks: taskViewsLocked(j),
	}
}

func (s *Service) buildTaskViews(id string) []TaskView {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return []TaskView{}
	}
	return taskViewsLocked(j)
}

func (s *Service) buildEventTimeHealth(id string) EventTimeHealth {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return EventTimeHealth{SourceWatermarks: []TaskWatermark{}}
	}
	return eventTimeHealthLocked(j)
}

func (s *Service) jobExists(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.jobs[id]
	return ok
}

func (s *Service) jobGraphHash(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return "", false
	}
	return j.graphHash, true
}
