package integration

import (
	"encoding/json"
	"testing"
	"time"
)

func TestWorkerKillRecoveryProducesCorrectCommittedOutput(t *testing.T) {
	c := newCluster(t, 3, 8, 3*time.Second)
	c.generateOrders(1200, 3, false)
	jobID := "kill-recovery"
	specYAML := windowSlowSpec(jobID, c.fixtureDir(), 3, 3, 1000, 10000, 15, 150)
	if err := c.submit(specYAML); err != nil {
		t.Fatalf("submit: %v", err)
	}
	c.waitFor("running job with committed checkpoint", 40*time.Second, func() bool {
		data, _, err := c.httpDo("GET", "/api/v1/jobs/"+jobID, nil)
		if err != nil {
			return false
		}
		var d struct {
			State                   string `json:"state"`
			LastCommittedCheckpoint uint64 `json:"last_committed_checkpoint"`
		}
		if json.Unmarshal(data, &d) != nil {
			return false
		}
		return d.State == "RUNNING" && d.LastCommittedCheckpoint >= 1
	})

	wdata, _, _ := c.httpDo("GET", "/api/v1/workers", nil)
	var wr struct {
		Workers []struct {
			ID     string   `json:"id"`
			Status string   `json:"status"`
			Tasks  []string `json:"tasks"`
		} `json:"workers"`
	}
	_ = json.Unmarshal(wdata, &wr)
	victim := ""
	for _, w := range wr.Workers {
		if w.Status == "ACTIVE" && len(w.Tasks) > 0 {
			victim = w.ID
			break
		}
	}
	if victim == "" {
		t.Fatalf("no worker hosting tasks found")
	}
	t.Logf("killing worker %s while job %s is RUNNING", victim, jobID)
	c.killWorker(victim)

	c.waitJobState(jobID, "FINISHED")
	rows := verifyAgainstOracle(t, c, jobID, specYAML)
	if rows == 0 {
		t.Fatalf("expected non-empty oracle output")
	}

	rbody, _, _ := c.httpDo("GET", "/api/v1/jobs/"+jobID+"/recoveries", nil)
	var rr struct {
		Recoveries []struct {
			FailedAttempt     uint64 `json:"failed_attempt"`
			NewAttempt        uint64 `json:"new_attempt"`
			Reason            string `json:"reason"`
			RestoreCheckpoint uint64 `json:"restore_checkpoint"`
			DurationMs        int64  `json:"duration_ms"`
			CompletedAt       string `json:"completed_at"`
		} `json:"recoveries"`
	}
	if err := json.Unmarshal(rbody, &rr); err != nil {
		t.Fatalf("decode recoveries: %v", err)
	}
	if len(rr.Recoveries) == 0 {
		t.Fatalf("expected recovery event, got none: %s", string(rbody))
	}
	rec := rr.Recoveries[0]
	if rec.FailedAttempt != 1 || rec.NewAttempt != 2 || rec.RestoreCheckpoint < 1 || rec.DurationMs < 0 || rec.CompletedAt == "" {
		t.Fatalf("unexpected recovery event: %+v", rec)
	}
	t.Logf("recovery event: failed=%d new=%d restore_checkpoint=%d duration_ms=%d reason=%s",
		rec.FailedAttempt, rec.NewAttempt, rec.RestoreCheckpoint, rec.DurationMs, rec.Reason)

	// A channel failure may trigger reassignment before the heartbeat lease expires.
	c.waitFor("lost worker marked DEAD", 10*time.Second, func() bool {
		data, _, err := c.httpDo("GET", "/api/v1/workers", nil)
		if err != nil || json.Unmarshal(data, &wr) != nil {
			return false
		}
		for _, w := range wr.Workers {
			if w.ID == victim && w.Status == "DEAD" {
				return true
			}
		}
		return false
	})
	wdata, _, _ = c.httpDo("GET", "/api/v1/workers", nil)
	foundDead := false
	_ = json.Unmarshal(wdata, &wr)
	for _, w := range wr.Workers {
		if w.ID == victim && w.Status == "DEAD" {
			foundDead = true
		}
	}
	if !foundDead {
		t.Fatalf("expected victim %s to be marked DEAD: %s", victim, string(wdata))
	}
}
