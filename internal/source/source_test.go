package source

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseLineRejectPolicy(t *testing.T) {
	base := int64(1767261600000)
	valid := []byte(`{"event_time_ms":1767261605000,"payload":{"product":"P","amount_paise":100}}`)
	ev, pe := ParseLine("orders", 0, 0, valid, []string{"product", "amount_paise"}, 1024)
	if pe != nil || ev == nil {
		t.Fatalf("valid line rejected: %+v", pe)
	}
	if ev.ID != "orders:0:0" || ev.EventTimeMs != base+5000 || ev.Offset != 0 {
		t.Fatalf("unexpected event identity: %+v", ev)
	}
	cases := []struct {
		line string
		want string
	}{
		{`{bad json`, "malformed_json"},
		{`{"payload":{"product":"P"}}`, "missing_event_time"},
		{`{"event_time_ms":0,"payload":{"product":"P"}}`, "invalid_event_time"},
		{`{"event_time_ms":5,"payload":[1]}`, "invalid_payload"},
		{`{"event_time_ms":5,"payload":{"product":"P"}}`, "missing_required_field"},
	}
	for _, tc := range cases {
		_, pe := ParseLine("orders", 0, 0, []byte(tc.line), []string{"product", "amount_paise"}, 1024)
		if pe == nil || pe.Reason != tc.want {
			t.Fatalf("line %q: got %+v, want reason %s", tc.line, pe, tc.want)
		}
	}
	// Oversized record.
	big := make([]byte, 2048)
	for i := range big {
		big[i] = 'a'
	}
	if _, pe := ParseLine("orders", 0, 0, big, nil, 1024); pe == nil || pe.Reason != "record_too_large" {
		t.Fatalf("oversized line should be rejected: %+v", pe)
	}
}

func TestPartitionReaderOffsetsIncompleteTrailingLineAndRestore(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "orders-0.jsonl")
	l1 := `{"event_time_ms":100,"payload":{"product":"A","amount_paise":1}}` + "\n"
	l2 := `{"event_time_ms":200,"payload":{"product":"B","amount_paise":2}}` + "\n"
	if err := os.WriteFile(path, []byte(l1+l2+`{"event_time_ms":300`), 0o644); err != nil {
		t.Fatal(err)
	}
	pr, err := NewPartitionReader(specForTest(dir), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()
	line, start, ok, err := pr.ReadLine()
	if err != nil || !ok || start != 0 || string(line) != l1 {
		t.Fatalf("first line mismatch: ok=%v start=%d line=%q err=%v", ok, start, line, err)
	}
	// Snapshot state after first line; trailing partial line must NOT be consumed.
	st := pr.State()
	if st.NextOffset != int64(len(l1)) {
		t.Fatalf("next offset = %d, want %d", st.NextOffset, len(l1))
	}
	line2, start2, ok2, _ := pr.ReadLine()
	if !ok2 || start2 != int64(len(l1)) || string(line2) != l2 {
		t.Fatalf("second line mismatch: ok=%v start=%d", ok2, start2)
	}
	_, _, ok3, _ := pr.ReadLine()
	if ok3 {
		t.Fatalf("incomplete trailing line must not be returned")
	}
	if !pr.HasIncompleteTrailingLine() {
		t.Fatalf("expected incomplete trailing line detected")
	}
	// Restore from snapshot and verify replay from saved offset.
	pr2, err := NewPartitionReader(specForTest(dir), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer pr2.Close()
	if err := pr2.Restore(st); err != nil {
		t.Fatalf("restore: %v", err)
	}
	replayed, rs, rok, _ := pr2.ReadLine()
	if !rok || rs != int64(len(l1)) || string(replayed) != l2 {
		t.Fatalf("replay from saved offset mismatch: ok=%v start=%d", rok, rs)
	}
	// Tampered prefix must fail restore.
	bad := st
	bad.PrefixSHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
	pr3, _ := NewPartitionReader(specForTest(dir), 0)
	defer pr3.Close()
	if err := pr3.Restore(bad); err == nil {
		t.Fatalf("tampered prefix digest should fail restore")
	}
}
