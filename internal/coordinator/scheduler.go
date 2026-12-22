package coordinator

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/streamforge/streamforge/internal/core"
	"github.com/streamforge/streamforge/internal/store"
)

func (s *Service) schedulerLoop(ctx context.Context) {
	defer s.wg.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.tick()
		}
	}
}

func (s *Service) tick() {
	var actions []action
	now := time.Now()
	s.mu.Lock()
	// Worker liveness: detect heartbeat expiry and recover affected jobs.
	for _, w := range s.workers {
		if w.Status == workerActive && now.Sub(w.LastHB) > s.cfg.HeartbeatTimeout {
			w.Status = workerDead
			_ = s.db.SetWorkerStatus(w.ID, workerDead, w.LastHB)
			s.registry.CounterAdd("streamforge_worker_failures_total", map[string]string{"worker": w.ID}, 1)
			log.Printf("coordinator: worker %s marked DEAD (heartbeat timeout)", w.ID)
			for _, job := range s.jobs {
				if job.terminal() {
					continue
				}
				if _, onWorker := job.placementsByWorker()[w.ID]; onWorker {
					reason := fmt.Sprintf("worker %s heartbeat timeout", w.ID)
					if act, failed := s.failAttemptLocked(job, job.attempt, reason, now); failed {
						actions = append(actions, act)
					}
				}
			}
		}
	}
	for _, job := range s.jobs {
		if job.terminal() {
			continue
		}
		s.sampleMetricsLocked(job, now)
		switch job.state {
		case StateValidated:
			if job.attempt == 0 && !job.deploying {
				if act, ok := s.scheduleDeployLocked(job, 1, "initial", now); ok {
					actions = append(actions, act)
				}
			}
		case StateRecovering:
			if !job.deploying {
				if act, ok := s.scheduleDeployLocked(job, job.attempt, "recovery", now); ok {
					actions = append(actions, act)
				}
			}
		case StateRunning, StateCheckpointing:
			if job.active != nil {
				timeout := time.Duration(job.spec.Checkpoint.TimeoutMs) * time.Millisecond
				if now.Sub(job.active.startedAt) > timeout {
					var missing []string
					for id := range job.expected {
						if _, ok := job.acks[id]; !ok {
							missing = append(missing, id)
						}
					}
					sortStrings(missing)
					reason := fmt.Sprintf("checkpoint %d timed out after %s (missing acks: %s)", job.active.id, timeout, strings.Join(missing, ","))
					if act, failed := s.failAttemptLocked(job, job.attempt, reason, now); failed {
						actions = append(actions, act)
					}
				}
			} else if job.state == StateRunning {
				if job.allExhausted && !job.finalCommitted {
					if act, ok := s.beginCheckpointLocked(job, "final", true, now); ok {
						actions = append(actions, act)
					}
				} else if !job.finalCommitted && now.Sub(job.lastCkptAt) >= time.Duration(job.spec.Checkpoint.IntervalMs)*time.Millisecond {
					if act, ok := s.beginCheckpointLocked(job, "interval", false, now); ok {
						actions = append(actions, act)
					}
				}
			}
			if job.state == StateCheckpointing && job.finalCommitted && job.allDone() {
				s.finishJobLocked(job, now)
			}
		}
	}
	s.mu.Unlock()
	for _, act := range actions {
		s.executeAction(act)
	}
}

// sampleMetricsLocked aggregates task metrics into a periodic DB sample (~1/s).
func (s *Service) sampleMetricsLocked(job *jobRuntime, now time.Time) {
	if job.lastSampleAt.IsZero() {
		job.lastSampleAt = now
		return
	}
	if now.Sub(job.lastSampleAt) < time.Second {
		return
	}
	var read, processed, out, lateAcc, lateRej, rejected, queueRec, queueBytes, stateBytes int64
	watermark := int64(0)
	haveWM := false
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
		for _, ch := range snap.Channels {
			queueRec += int64(ch.Records)
			queueBytes += ch.Bytes
		}
		if snap.Watermark > core.NoWatermark && snap.Watermark != core.TerminalWatermark {
			if !haveWM || snap.Watermark < watermark {
				watermark = snap.Watermark
				haveWM = true
			}
		}
	}
	dt := now.Sub(job.lastSampleAt).Seconds()
	if dt <= 0 {
		dt = 1
	}
	rate := float64(processed-job.lastSampleProcessed) / dt
	if rate < 0 {
		rate = 0
	}
	job.lastSampleProcessed = processed
	job.lastSampleAt = now
	_ = s.db.InsertMetricsSample(store.MetricsSample{
		JobID: job.id, TS: now, EventsRead: read, EventsProcessed: processed, EventsOut: out,
		LateAccepted: lateAcc, LateRejected: lateRej, Rejected: rejected,
		QueueRecords: queueRec, QueueBytes: queueBytes, StateBytes: stateBytes,
		WatermarkMs: watermark, CommittedRecords: job.committedRecs, Rate: rate,
	})
	if now.Second() == 0 {
		_ = s.db.PruneMetricsSamples(job.id, 600)
	}
}
