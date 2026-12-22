package graph

import (
	"fmt"
	"strings"

	"github.com/streamforge/streamforge/internal/operators"
)

// ValidationError collects all graph validation problems.
type ValidationError struct {
	Problems []string
}

func (e *ValidationError) Error() string {
	return "job validation failed: " + strings.Join(e.Problems, "; ")
}

type nodeInfo struct {
	id   string
	kind string // source | operator | sink
	typ  string
}

type resolvedGraph struct {
	nodes   map[string]nodeInfo
	order   []string // deterministic topological order (includes "__sink__")
	inputs  map[string][]string
	keyed   map[string]bool
	opByID  map[string]OperatorSpec
	srcByID map[string]SourceSpec
}

type validator struct {
	spec     *JobSpec
	problems []string
	nodes    map[string]nodeInfo
	opByID   map[string]OperatorSpec
	srcByID  map[string]SourceSpec
	inputs   map[string][]string
}

func (v *validator) add(format string, args ...any) {
	v.problems = append(v.problems, fmt.Sprintf(format, args...))
}

// Validate checks a job specification against the Blueprint Page 07 rules.
func Validate(spec *JobSpec) error {
	_, problems := validateProblems(spec.Normalize())
	if len(problems) > 0 {
		return &ValidationError{Problems: problems}
	}
	return nil
}

func validateProblems(spec *JobSpec) (*resolvedGraph, []string) {
	v := &validator{
		spec:   spec,
		nodes:  map[string]nodeInfo{},
		opByID: map[string]OperatorSpec{},
		srcByID: map[string]SourceSpec{},
		inputs: map[string][]string{},
	}
	v.checkBasics()
	v.resolveInputs()
	rg := v.buildGraph()
	return rg, v.problems
}

func (v *validator) checkBasics() {
	spec := v.spec
	if !isValidID(spec.Job) {
		v.add("job: id %q must match [A-Za-z0-9][A-Za-z0-9_-]* and must not start with __", spec.Job)
	}
	if spec.Parallelism < 1 || spec.Parallelism > 64 {
		v.add("parallelism must be between 1 and 64 (got %d)", spec.Parallelism)
	}
	seen := map[string]string{}
	register := func(id, kind string) {
		if !isValidID(id) {
			v.add("%s: invalid id %q", kind, id)
			return
		}
		if prev, ok := seen[id]; ok {
			v.add("duplicate node id %q (%s and %s)", id, prev, kind)
			return
		}
		seen[id] = kind
	}

	if len(spec.Sources) == 0 {
		v.add("at least one source is required")
	}
	for _, src := range spec.Sources {
		register(src.ID, "source")
		v.nodes[src.ID] = nodeInfo{id: src.ID, kind: "source", typ: "jsonl"}
		v.srcByID[src.ID] = src
		if src.Type != "jsonl" {
			v.add("source %s: unsupported type %q (want jsonl)", src.ID, src.Type)
		}
		if strings.TrimSpace(src.Path) == "" {
			v.add("source %s: path is required", src.ID)
		}
		if src.Partitions < 1 {
			v.add("source %s: partitions must be >= 1", src.ID)
		}
		if src.OutOfOrderMs < 0 {
			v.add("source %s: out_of_order_ms must be >= 0", src.ID)
		}
	}

	for _, op := range spec.Operators {
		register(op.ID, "operator")
		v.nodes[op.ID] = nodeInfo{id: op.ID, kind: "operator", typ: op.Type}
		v.opByID[op.ID] = op
		switch op.Type {
		case "filter", "map":
			if !operators.FnExists(op.Type, op.Fn) {
				v.add("operator %s: %s function %q is not registered", op.ID, op.Type, op.Fn)
			}
		case "keyBy":
			if strings.TrimSpace(op.Field) == "" {
				v.add("operator %s: keyBy requires field", op.ID)
			}
		case "tumbling":
			if op.SizeMs <= 0 {
				v.add("operator %s: tumbling requires size_ms > 0", op.ID)
			}
			if op.AllowedLatenessMs < 0 {
				v.add("operator %s: allowed_lateness_ms must be >= 0", op.ID)
			}
			if !operators.FnExists("tumbling", op.Fn) {
				v.add("operator %s: aggregate function %q is not registered", op.ID, op.Fn)
			}
		case "join":
			if op.IntervalMs < 0 {
				v.add("operator %s: interval_ms must be >= 0", op.ID)
			}
			if op.GraceMs < 0 {
				v.add("operator %s: grace_ms must be >= 0", op.ID)
			}
		default:
			v.add("operator %s: unsupported type %q", op.ID, op.Type)
		}
	}

	if spec.Sink.Type != "checkpoint_file" {
		v.add("sink: unsupported type %q (want checkpoint_file)", spec.Sink.Type)
	}
	if spec.Sink.SlowRecordDelayMs < 0 {
		v.add("sink: slow_record_delay_ms must be >= 0")
	}
	if spec.Checkpoint.IntervalMs <= 0 {
		v.add("checkpoint.interval_ms must be > 0")
	}
	if spec.Checkpoint.TimeoutMs <= 0 {
		v.add("checkpoint.timeout_ms must be > 0")
	}
}
