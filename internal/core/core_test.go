package core

import "testing"

func TestStablePartitioning(t *testing.T) {
	a := StableHashString("Laptop")
	b := StableHashString("Laptop")
	if a != b {
		t.Fatalf("hash not deterministic")
	}
	if a == StableHashString("Phone") {
		t.Fatalf("unexpected hash collision")
	}
	// Same key always lands on the same partition.
	for p := 1; p <= 8; p++ {
		got := PartitionForKey("Laptop", p)
		if got < 0 || got >= p {
			t.Fatalf("partition out of range: %d for p=%d", got, p)
		}
		if PartitionForKey("Laptop", p) != got {
			t.Fatalf("partition not stable")
		}
	}
	key, err := ExtractKeyField([]byte(`{"order":{"id":"A-1"},"amount":10}`), "order.id")
	if err != nil || key != "A-1" {
		t.Fatalf("nested key extraction failed: key=%q err=%v", key, err)
	}
	if _, err := ExtractKeyField([]byte(`{"amount":10}`), "missing"); err == nil {
		t.Fatalf("missing key field should error")
	}
}

func TestEnvelopeKindsAndSize(t *testing.T) {
	ev := &Event{ID: "e", Payload: []byte(`{"a":1}`)}
	env := DataEnvelope(2, "ch", 7, ev)
	if env.Kind != KindData || env.Attempt != 2 || env.Sequence != 7 {
		t.Fatalf("bad data envelope: %+v", env)
	}
	if EnvelopeSize(env) <= 96 {
		t.Fatalf("size should include payload")
	}
	if BarrierEnvelope(1, "c", 1, 9).Checkpoint != 9 {
		t.Fatalf("barrier checkpoint lost")
	}
	if EndEnvelope(1, "c", 2).Kind != KindEnd {
		t.Fatalf("end kind wrong")
	}
}
