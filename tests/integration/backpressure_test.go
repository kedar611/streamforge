package integration

import (
	"encoding/json"
	"testing"
	"time"
)

func TestBackpressureBoundedQueuesAndCorrectness(t *testing.T) {
	c := newCluster(t, 3, 8, 1500*time.Millisecond)
	c.generateOrders(600, 3, false)
	jobID := "backpressure"
	specYAML := windowSlowSpec(jobID, c.fixtureDir(), 3, 3, 1000, 10000, 12, 150)
	if err := c.submit(specYAML); err != nil {
		t.Fatalf("submit: %v", err)
	}
	var maxPeakRecords, maxPeakBytes, maxBlocked int64
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if c.jobState(jobID) == "FINISHED" {
			break
		}
		data, _, err := c.httpDo("GET", "/api/v1/jobs/"+jobID, nil)
		if err == nil {
			var d struct {
				Tasks []struct {
					Metrics *struct {
						Channels []struct {
							PeakRecords  int   `json:"peak_records"`
							PeakBytes    int64 `json:"peak_bytes"`
							BlockedSends int64 `json:"blocked_sends"`
						} `json:"channels"`
					} `json:"metrics"`
				} `json:"tasks"`
			}
			if json.Unmarshal(data, &d) == nil {
				for _, task := range d.Tasks {
					if task.Metrics == nil {
						continue
					}
					for _, ch := range task.Metrics.Channels {
						if int64(ch.PeakRecords) > maxPeakRecords {
							maxPeakRecords = int64(ch.PeakRecords)
						}
						if ch.PeakBytes > maxPeakBytes {
							maxPeakBytes = ch.PeakBytes
						}
						if ch.BlockedSends > maxBlocked {
							maxBlocked = ch.BlockedSends
						}
					}
				}
			}
		}
		time.Sleep(60 * time.Millisecond)
	}
	c.waitJobState(jobID, "FINISHED")
	verifyAgainstOracle(t, c, jobID, specYAML)
	if maxPeakRecords > 64 {
		t.Fatalf("bounded queue record cap exceeded: peak=%d cap=64", maxPeakRecords)
	}
	if maxPeakBytes > 1<<20 {
		t.Fatalf("bounded queue byte cap exceeded: peak=%d cap=%d", maxPeakBytes, 1<<20)
	}
	t.Logf("observed queue peaks: records=%d/64 bytes=%d/%d blocked_sends=%d", maxPeakRecords, maxPeakBytes, 1<<20, maxBlocked)
	if maxPeakRecords == 0 {
		t.Fatalf("expected observable queue occupancy during slow-sink run")
	}
}
