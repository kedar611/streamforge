package graph

import "sort"

func uniqueStrings(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func (v *validator) resolveInputs() {
	spec := v.spec
	for _, op := range spec.Operators {
		raw := op.Inputs
		if op.Type != "join" {
			raw = []string{op.Input}
		}
		if op.Type == "join" {
			if len(raw) != 2 || raw[0] == "" || raw[1] == "" {
				v.add("operator %s: join requires exactly two inputs", op.ID)
				continue
			}
		} else if len(raw) != 1 || raw[0] == "" {
			v.add("operator %s: missing input", op.ID)
			continue
		}
		var valid []string
		for _, in := range raw {
			if in == op.ID {
				v.add("operator %s: cannot consume its own output", op.ID)
				continue
			}
			ni, ok := v.nodes[in]
			if !ok {
				v.add("operator %s: input %q is not a defined source or operator", op.ID, in)
				continue
			}
			if ni.kind == "sink" {
				v.add("operator %s: input %q cannot be a sink", op.ID, in)
				continue
			}
			valid = append(valid, in)
		}
		v.inputs[op.ID] = valid
	}
	var sinkInputs []string
	if spec.Sink.Input == "" {
		v.add("sink: input is required")
	} else if ni, ok := v.nodes[spec.Sink.Input]; !ok {
		v.add("sink: input %q is not a defined source or operator", spec.Sink.Input)
	} else if ni.kind == "sink" {
		v.add("sink: input %q cannot be a sink", spec.Sink.Input)
	} else {
		sinkInputs = []string{spec.Sink.Input}
	}
	v.inputs[SinkNodeID] = sinkInputs
}

func (v *validator) buildGraph() *resolvedGraph {
	spec := v.spec
	// Deterministic topological sort (Kahn) over sources, operators and sink.
	allNodes := []string{SinkNodeID}
	for _, src := range spec.Sources {
		allNodes = append(allNodes, src.ID)
	}
	for _, op := range spec.Operators {
		allNodes = append(allNodes, op.ID)
	}
	indeg := map[string]int{}
	dependents := map[string][]string{}
	for _, n := range allNodes {
		indeg[n] = 0
	}
	for _, op := range spec.Operators {
		deps := uniqueStrings(v.inputs[op.ID])
		indeg[op.ID] = len(deps)
		for _, d := range deps {
			dependents[d] = append(dependents[d], op.ID)
		}
	}
	sinkDeps := uniqueStrings(v.inputs[SinkNodeID])
	indeg[SinkNodeID] = len(sinkDeps)
	for _, d := range sinkDeps {
		dependents[d] = append(dependents[d], SinkNodeID)
	}
	ready := []string{}
	for _, n := range allNodes {
		if indeg[n] == 0 {
			ready = append(ready, n)
		}
	}
	sort.Strings(ready)
	order := make([]string, 0, len(allNodes))
	for len(ready) > 0 {
		n := ready[0]
		ready = ready[1:]
		order = append(order, n)
		for _, dep := range dependents[n] {
			indeg[dep]--
			if indeg[dep] == 0 {
				ready = append(ready, dep)
				sort.Strings(ready)
			}
		}
	}
	if len(order) != len(allNodes) {
		v.add("job graph contains a cycle")
	}

	keyed := map[string]bool{}
	for _, n := range order {
		ni, ok := v.nodes[n]
		if !ok {
			continue
		}
		if ni.kind == "source" {
			keyed[n] = false
			continue
		}
		op := v.opByID[n]
		switch op.Type {
		case "keyBy":
			keyed[n] = true
		case "filter", "map":
			if in := v.inputs[n]; len(in) == 1 {
				keyed[n] = keyed[in[0]]
			}
		case "tumbling":
			if in := v.inputs[n]; len(in) == 1 {
				if !keyed[in[0]] {
					v.add("operator %s: tumbling window requires a keyBy upstream", op.ID)
				}
			}
			keyed[n] = true
		case "join":
			for _, in := range v.inputs[n] {
				if !keyed[in] {
					v.add("operator %s: join input %q must be keyed by a keyBy operator", op.ID, in)
				}
			}
			keyed[n] = true
		}
	}

	return &resolvedGraph{
		nodes:   v.nodes,
		order:   order,
		inputs:  v.inputs,
		keyed:   keyed,
		opByID:  v.opByID,
		srcByID: v.srcByID,
	}
}
