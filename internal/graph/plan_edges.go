package graph

import "fmt"

func (b *planBuilder) connectAll(norm *JobSpec) {
	plan := b.plan
	connect := func(toTasks []*PlanTask, port int, rawInput string) {
		producerNode := rawInput
		mode := "forward"
		keyField := ""
		for {
			ni, ok := b.rg.nodes[producerNode]
			if !ok {
				return
			}
			if ni.kind == "operator" && ni.typ == "keyBy" {
				op := b.rg.opByID[producerNode]
				producerNode = op.Input
				mode = "hash"
				keyField = op.Field
				continue
			}
			break
		}
		for _, from := range b.tasksByNode[producerNode] {
			for _, to := range toTasks {
				if mode == "forward" && from.Index != to.Index {
					continue
				}
				chID := fmt.Sprintf("%s->%s:p%d", from.ID, to.ID, port)
				if b.edgeSeen[chID] {
					continue
				}
				b.edgeSeen[chID] = true
				from.Outputs = append(from.Outputs, PlanOutput{
					ChannelID: chID, ToTask: to.ID, ToIndex: to.Index, ToParallelism: to.Parallelism,
					Mode: mode, KeyField: keyField, Stream: "main",
				})
				to.Inputs = append(to.Inputs, PlanInput{ChannelID: chID, FromTask: from.ID, Port: port})
				plan.Edges = append(plan.Edges, PlanEdge{ChannelID: chID, FromTask: from.ID, ToTask: to.ID, Stream: "main", Mode: mode})
			}
		}
	}

	// Wire operator inputs in topological order.
	for _, nodeID := range b.rg.order {
		ni, ok := b.rg.nodes[nodeID]
		if !ok || ni.kind != "operator" || ni.typ == "keyBy" {
			continue
		}
		for port, raw := range b.rg.inputs[nodeID] {
			connect(b.tasksByNode[nodeID], port, raw)
		}
	}
	// Wire sink inputs.
	for port, raw := range b.rg.inputs[SinkNodeID] {
		connect(b.tasksByNode[SinkNodeID], port, raw)
	}

	addSide := func(from, to *PlanTask, stream string) {
		chID := fmt.Sprintf("%s->%s:p0", from.ID, to.ID)
		if b.edgeSeen[chID] {
			return
		}
		b.edgeSeen[chID] = true
		from.Outputs = append(from.Outputs, PlanOutput{
			ChannelID: chID, ToTask: to.ID, ToIndex: 0, ToParallelism: 1, Mode: "single", Stream: stream,
		})
		to.Inputs = append(to.Inputs, PlanInput{ChannelID: chID, FromTask: from.ID, Port: 0})
		plan.Edges = append(plan.Edges, PlanEdge{ChannelID: chID, FromTask: from.ID, ToTask: to.ID, Stream: stream, Mode: "single"})
	}

	// Side outputs: sources and operators emit rejected records; stateful event-time
	// operators emit late records. Barriers travel on every outgoing channel including
	// side outputs (so side sinks align and snapshot too).
	for _, t := range plan.Tasks {
		if t.Kind == "source" || t.Kind == "operator" {
			addSide(t, b.rejectTask, "reject")
		}
	}
	if b.lateTask != nil {
		for _, t := range plan.Tasks {
			if t.Kind == "operator" && (t.OperatorType == "tumbling" || t.OperatorType == "join") {
				addSide(t, b.lateTask, "late")
			}
		}
	}

	// Logical node descriptions for the API/dashboard.
	for _, nodeID := range b.rg.order {
		if nodeID == SinkNodeID {
			continue
		}
		ni, ok := b.rg.nodes[nodeID]
		if !ok {
			continue
		}
		node := PlanNode{
			ID: nodeID, Kind: ni.kind, Parallelism: norm.Parallelism, Keyed: b.rg.keyed[nodeID], Inputs: b.rg.inputs[nodeID],
		}
		if ni.kind == "source" {
			node.Type = "jsonl"
		} else {
			node.Type = ni.typ
		}
		for _, t := range b.tasksByNode[nodeID] {
			node.Tasks = append(node.Tasks, t.ID)
		}
		plan.Nodes = append(plan.Nodes, node)
	}
	sinkNode := PlanNode{ID: SinkNodeID, Type: "checkpoint_file", Kind: "sink", Parallelism: norm.Parallelism, Inputs: b.rg.inputs[SinkNodeID]}
	for _, t := range b.tasksByNode[SinkNodeID] {
		sinkNode.Tasks = append(sinkNode.Tasks, t.ID)
	}
	plan.Nodes = append(plan.Nodes, sinkNode)
	if b.lateTask != nil {
		var srcs []string
		for _, e := range plan.Edges {
			if e.ToTask == LateNodeID {
				srcs = append(srcs, e.FromTask)
			}
		}
		plan.Nodes = append(plan.Nodes, PlanNode{ID: LateNodeID, Type: "side_sink", Kind: "sink", Parallelism: 1, Inputs: srcs, Tasks: []string{LateNodeID}})
	}
	var rejSrcs []string
	for _, e := range plan.Edges {
		if e.ToTask == RejectNodeID {
			rejSrcs = append(rejSrcs, e.FromTask)
		}
	}
	plan.Nodes = append(plan.Nodes, PlanNode{ID: RejectNodeID, Type: "side_sink", Kind: "sink", Parallelism: 1, Inputs: rejSrcs, Tasks: []string{RejectNodeID}})
}
