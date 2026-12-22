package sink

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"sort"

	"github.com/streamforge/streamforge/internal/checkpoint"
	"github.com/streamforge/streamforge/internal/core"
)

// VerifyStats is the result of comparing committed output against an independent oracle.
type VerifyStats struct {
	ExpectedRows        int      `json:"expected_rows"`
	ActualRows          int      `json:"actual_rows"`
	MissingRows         []string `json:"missing_rows"`
	ExtraRows           []string `json:"extra_rows"`
	DuplicateRows       []string `json:"duplicate_rows"`
	ValueMismatches     []string `json:"value_mismatches"`
	ParticipantProblems []string `json:"participant_problems"`
	Passed              bool     `json:"passed"`
}

// CanonicalRecord returns a canonical JSON representation of an output record with
// payload object keys sorted and integer precision preserved.
func CanonicalRecord(rec core.OutputRecord) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(rec.Payload))
	dec.UseNumber()
	var payload any
	if err := dec.Decode(&payload); err != nil {
		return "", err
	}
	canon := struct {
		ID          string `json:"id"`
		Key         string `json:"key,omitempty"`
		EventTimeMs int64  `json:"event_time_ms"`
		Payload     any    `json:"payload"`
	}{rec.ID, rec.Key, rec.EventTimeMs, payload}
	b, err := json.Marshal(canon)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// ReadRecordsFile reads JSONL output records (e.g. oracle expected.jsonl).
func ReadRecordsFile(path string) ([]core.OutputRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []core.OutputRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec core.OutputRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// VerifyCommitted compares committed main-stream output against expected.jsonl rows.
func VerifyCommitted(store *checkpoint.Store, jobID, graphHash, expectedPath string) (*VerifyStats, error) {
	stats := &VerifyStats{MissingRows: []string{}, ExtraRows: []string{}, DuplicateRows: []string{}, ValueMismatches: []string{}, ParticipantProblems: []string{}}
	problems, err := VerifyManifests(store, jobID, graphHash)
	if err != nil {
		return nil, err
	}
	stats.ParticipantProblems = append(stats.ParticipantProblems, problems...)

	expected, err := ReadRecordsFile(expectedPath)
	if err != nil {
		return nil, err
	}
	res, err := ReadCommitted(store, jobID, graphHash, "main", 0)
	if err != nil {
		return nil, err
	}
	stats.ExpectedRows = len(expected)
	stats.ActualRows = len(res.Records)

	expMap := map[string]string{}
	for _, rec := range expected {
		c, err := CanonicalRecord(rec)
		if err != nil {
			return nil, err
		}
		expMap[rec.ID] = c
	}
	actCount := map[string]int{}
	actMap := map[string]string{}
	for _, rec := range res.Records {
		actCount[rec.ID]++
		c, err := CanonicalRecord(rec)
		if err != nil {
			return nil, err
		}
		actMap[rec.ID] = c
	}
	for id, c := range expMap {
		got, ok := actMap[id]
		if !ok {
			stats.MissingRows = append(stats.MissingRows, id)
			continue
		}
		if got != c {
			stats.ValueMismatches = append(stats.ValueMismatches, id)
		}
	}
	for id := range actMap {
		if _, ok := expMap[id]; !ok {
			stats.ExtraRows = append(stats.ExtraRows, id)
		}
	}
	for id, n := range actCount {
		if n > 1 {
			stats.DuplicateRows = append(stats.DuplicateRows, id)
		}
	}
	sort.Strings(stats.MissingRows)
	sort.Strings(stats.ExtraRows)
	sort.Strings(stats.DuplicateRows)
	sort.Strings(stats.ValueMismatches)
	stats.Passed = len(stats.MissingRows) == 0 && len(stats.ExtraRows) == 0 &&
		len(stats.DuplicateRows) == 0 && len(stats.ValueMismatches) == 0 &&
		len(stats.ParticipantProblems) == 0 && stats.ExpectedRows == stats.ActualRows
	return stats, nil
}
