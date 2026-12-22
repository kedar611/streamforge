package graph

import (
	"strings"
	"testing"
)

func TestOrdersPlanShape(t *testing.T) {
	spec, err := Parse([]byte(`job: orders
parallelism: 3
sources:
  - {id: orders, type: jsonl, path: data, partitions: 3}
operators:
  - {id: valid, type: filter, fn: amount_ge_100000}
  - {id: by_product, type: keyBy, field: product}
  - {id: minute, type: tumbling, size_ms: 60000, allowed_lateness_ms: 10000, fn: sum_count}
sink: {type: checkpoint_file}
`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	plan, err := BuildPlan(spec)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	// 3 sources + 3 filter + 3 window + 3 sink + 1 late + 1 reject = 14 tasks
	if len(plan.Tasks) != 14 {
		t.Fatalf("task count = %d, want 14", len(plan.Tasks))
	}
	kinds := plan.ExpectedKinds()
	if kinds["minute-1"] != "operator" || kinds["__late"] != "sink" || kinds["orders-0"] != "source" {
		t.Fatalf("unexpected task kinds: %v", kinds)
	}
	hash1, _ := GraphHash(spec)
	hash2, _ := GraphHash(spec.Normalize())
	if hash1 != hash2 || len(hash1) != 64 {
		t.Fatalf("graph hash not stable: %s vs %s", hash1, hash2)
	}
}

func TestValidationRejectsBadGraphs(t *testing.T) {
	cases := []struct {
		name string
		spec string
		want string
	}{
		{"unknown fn", `job: a
parallelism: 1
sources: [{id: s, type: jsonl, path: d, partitions: 1}]
operators: [{id: f, type: filter, fn: nope}]
sink: {type: checkpoint_file}`, "not registered"},
		{"missing keyBy", `job: a
parallelism: 1
sources: [{id: s, type: jsonl, path: d, partitions: 1}]
operators:
  - {id: w, type: tumbling, input: s, size_ms: 1000, fn: sum_count}
sink: {type: checkpoint_file}`, "keyBy upstream"},
		{"cycle", `job: a
parallelism: 1
sources: [{id: s, type: jsonl, path: d, partitions: 1}]
operators:
  - {id: a1, type: filter, input: a2, fn: accept_all}
  - {id: a2, type: filter, input: a1, fn: accept_all}
sink: {type: checkpoint_file, input: a1}`, "cycle"},
		{"duplicate id", `job: a
parallelism: 1
sources: [{id: s, type: jsonl, path: d, partitions: 1}]
operators:
  - {id: s, type: filter, input: s, fn: accept_all}
sink: {type: checkpoint_file, input: s}`, "duplicate node id"},
		{"join one input", `job: a
parallelism: 1
sources: [{id: s, type: jsonl, path: d, partitions: 1}]
operators:
  - {id: k, type: keyBy, input: s, field: id}
  - {id: j, type: join, inputs: [k], interval_ms: 10}
sink: {type: checkpoint_file, input: j}`, "exactly two inputs"},
		{"bad parallelism", `job: a
parallelism: 99
sources: [{id: s, type: jsonl, path: d, partitions: 1}]
sink: {type: checkpoint_file, input: s}`, "parallelism"},
	}
	for _, tc := range cases {
		spec, err := Parse([]byte(tc.spec))
		if err != nil {
			t.Fatalf("%s: parse: %v", tc.name, err)
		}
		err = Validate(spec)
		if err == nil {
			t.Fatalf("%s: expected validation error", tc.name)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: error %q missing %q", tc.name, err.Error(), tc.want)
		}
	}
}

func TestJoinPlanCoPartitionsBothSides(t *testing.T) {
	spec, err := Parse([]byte(`job: j
parallelism: 2
sources:
  - {id: orders, type: jsonl, path: d, partitions: 2}
  - {id: payments, type: jsonl, path: d, partitions: 2}
operators:
  - {id: ok, type: keyBy, input: orders, field: order_id}
  - {id: pk, type: keyBy, input: payments, field: order_id}
  - {id: join, type: join, inputs: [ok, pk], interval_ms: 1000, grace_ms: 100}
sink: {type: checkpoint_file, input: join}
`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	plan, err := BuildPlan(spec)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	// Each join task must have 2 inputs from each side = 4 inputs.
	for _, task := range plan.Tasks {
		if task.NodeID == "join" {
			if len(task.Inputs) != 4 {
				t.Fatalf("join task %s has %d inputs, want 4", task.ID, len(task.Inputs))
			}
			ports := map[int]int{}
			for _, in := range task.Inputs {
				ports[in.Port]++
			}
			if ports[0] != 2 || ports[1] != 2 {
				t.Fatalf("join ports unbalanced: %v", ports)
			}
		}
	}
}

func TestRejectTwoJobDocuments(t *testing.T) {
	if _, err := Parse([]byte("job: one\n---\njob: two\n")); err == nil {
		t.Fatal("unexpectedly accepted two jobs")
	}
}
