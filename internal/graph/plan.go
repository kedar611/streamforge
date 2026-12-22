package graph

import (
	"encoding/json"
	"fmt"

	"github.com/streamforge/streamforge/internal/operators"
)

const (
	SinkNodeID   = "__sink"
	LateNodeID   = "__late"
	RejectNodeID = "__reject"
)

// PlanInput is one physical input channel of a task.
type PlanInput struct {
	ChannelID string
	FromTask  string
	Port      int
}

// PlanOutput is one physical output channel of a task.
type PlanOutput struct {
	ChannelID     string
	ToTask        string
	ToIndex       int
	ToParallelism int
	Mode          string // forward | hash | single
	KeyField      string
	Stream        string // main | late | reject
	ToWorker      string
}

// PlanTask is one physical task instance of a logical node.
type PlanTask struct {
	ID           string
	NodeID       string
	Kind         string // source | operator | sink
	OperatorType string // source | filter | map | tumbling | join | sink
	SideKind     string // sink tasks: main | late | reject
	Index        int
	Parallelism  int
	Config       json.RawMessage
	Inputs       []PlanInput
	Outputs      []PlanOutput
}

// PlanNode describes a logical node (including fused keyBy and synthetic side sinks).
type PlanNode struct {
	ID          string   `json:"id"`
	Type        string   `json:"type"`
	Kind        string   `json:"kind"`
	Parallelism int      `json:"parallelism"`
	Keyed       bool     `json:"keyed"`
	Inputs      []string `json:"inputs"`
	Tasks       []string `json:"tasks"`
}

// PlanEdge describes a physical logical channel.
type PlanEdge struct {
	ChannelID string `json:"channel_id"`
	FromTask  string `json:"from_task"`
	ToTask    string `json:"to_task"`
	Stream    string `json:"stream"`
	Mode      string `json:"mode"`
}

// Plan is the physical execution plan derived from a validated JobSpec.
type Plan struct {
	JobID       string      `json:"job_id"`
	GraphHash   string      `json:"graph_hash"`
	Parallelism int         `json:"parallelism"`
	Tasks       []*PlanTask `json:"tasks"`
	Nodes       []PlanNode  `json:"nodes"`
	Edges       []PlanEdge  `json:"edges"`
}

// ExpectedKinds returns the exact expected participant set for checkpoints.
func (p *Plan) ExpectedKinds() map[string]string {
	out := make(map[string]string, len(p.Tasks))
	for _, t := range p.Tasks {
		out[t.ID] = t.Kind
	}
	return out
}

type planBuilder struct {
	plan        *Plan
	rg          *resolvedGraph
	tasksByNode map[string][]*PlanTask
	edgeSeen    map[string]bool
	lateTask    *PlanTask
	rejectTask  *PlanTask
}

func (b *planBuilder) addTask(t *PlanTask) *PlanTask {
	b.plan.Tasks = append(b.plan.Tasks, t)
	b.tasksByNode[t.NodeID] = append(b.tasksByNode[t.NodeID], t)
	return t
}

// BuildPlan validates a job spec and expands it into P task instances per logical node
// (Blueprint Page 07: logical-to-physical planning).
func BuildPlan(spec *JobSpec) (*Plan, error) {
	norm := spec.Normalize()
	rg, problems := validateProblems(norm)
	if len(problems) > 0 {
		return nil, &ValidationError{Problems: problems}
	}
	hash, err := GraphHash(norm)
	if err != nil {
		return nil, err
	}
	plan := &Plan{JobID: norm.Job, GraphHash: hash, Parallelism: norm.Parallelism}
	b := &planBuilder{
		plan:        plan,
		rg:          rg,
		tasksByNode: map[string][]*PlanTask{},
		edgeSeen:    map[string]bool{},
	}
	if err := b.createTasks(norm); err != nil {
		return nil, err
	}
	b.connectAll(norm)
	return plan, nil
}

func (b *planBuilder) createTasks(norm *JobSpec) error {
	P := norm.Parallelism
	// Source tasks.
	for _, src := range norm.Sources {
		cfg, err := json.Marshal(src)
		if err != nil {
			return err
		}
		for i := 0; i < P; i++ {
			b.addTask(&PlanTask{
				ID: fmt.Sprintf("%s-%d", src.ID, i), NodeID: src.ID, Kind: "source",
				OperatorType: "source", Index: i, Parallelism: P, Config: cfg,
			})
		}
	}
	// Operator tasks (keyBy is fused into edge routing).
	hasLate := false
	for _, nodeID := range b.rg.order {
		ni, ok := b.rg.nodes[nodeID]
		if !ok || ni.kind != "operator" {
			continue
		}
		op := b.rg.opByID[nodeID]
		if op.Type == "keyBy" {
			continue
		}
		if op.Type == "tumbling" || op.Type == "join" {
			hasLate = true
		}
		cfg, err := json.Marshal(operators.Config{
			OperatorID: op.ID, OperatorType: op.Type, Fn: op.Fn, KeyField: op.Field,
			ValueField: op.ValueField, SizeMs: op.SizeMs, AllowedLatenessMs: op.AllowedLatenessMs,
			IntervalMs: op.IntervalMs, GraceMs: op.GraceMs, MaxBufferRecords: op.MaxBufferRecords,
		})
		if err != nil {
			return err
		}
		for i := 0; i < P; i++ {
			b.addTask(&PlanTask{
				ID: fmt.Sprintf("%s-%d", op.ID, i), NodeID: op.ID, Kind: "operator",
				OperatorType: op.Type, Index: i, Parallelism: P, Config: cfg,
			})
		}
	}
	// Main sink tasks.
	sinkCfg, err := json.Marshal(norm.Sink)
	if err != nil {
		return err
	}
	for i := 0; i < P; i++ {
		b.addTask(&PlanTask{
			ID: fmt.Sprintf("%s-%d", SinkNodeID, i), NodeID: SinkNodeID, Kind: "sink",
			OperatorType: "sink", SideKind: "main", Index: i, Parallelism: P, Config: sinkCfg,
		})
	}
	// Synthetic side sink tasks (single task per side stream).
	if hasLate {
		cfg, _ := json.Marshal(SinkSpec{Type: "checkpoint_file", Path: "late"})
		b.lateTask = b.addTask(&PlanTask{
			ID: LateNodeID, NodeID: LateNodeID, Kind: "sink", OperatorType: "sink",
			SideKind: "late", Index: 0, Parallelism: 1, Config: cfg,
		})
	}
	rejectCfg, _ := json.Marshal(SinkSpec{Type: "checkpoint_file", Path: "reject"})
	b.rejectTask = b.addTask(&PlanTask{
		ID: RejectNodeID, NodeID: RejectNodeID, Kind: "sink", OperatorType: "sink",
		SideKind: "reject", Index: 0, Parallelism: 1, Config: rejectCfg,
	})
	return nil
}
