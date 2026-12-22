// Package oracle computes expected results independently of the streaming engine
// (Blueprint Page 21). It uses ordinary batch algorithms plus the declared late policy.
package oracle

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/streamforge/streamforge/internal/graph"
)

// oeEvent is an oracle-internal event.
type oeEvent struct {
	ID          string
	Key         string
	EventTimeMs int64
	PayloadRaw  []byte
	Payload     map[string]any
	Source      string
	Partition   int32
	Offset      int64
}

// ChainOp is one linear operator applied by the oracle (source -> ... -> stateful op).
type ChainOp struct {
	Type      string // filter | map | keyBy
	Fn        string
	KeyField  string
	OperatorID string
}

func decodeObj(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if m == nil {
		return nil, errors.New("payload is not an object")
	}
	return m, nil
}

func intField(m map[string]any, field string) (int64, error) {
	if field == "" {
		field = "amount_paise"
	}
	v, ok := m[field]
	if !ok {
		return 0, fmt.Errorf("missing field %q", field)
	}
	num, ok := v.(json.Number)
	if !ok {
		return 0, fmt.Errorf("field %q is not an integer", field)
	}
	i, err := num.Int64()
	if err != nil {
		return 0, fmt.Errorf("field %q is not an integer", field)
	}
	return i, nil
}

func stringField(m map[string]any, field string) (string, error) {
	v, ok := m[field]
	if !ok {
		return "", fmt.Errorf("missing field %q", field)
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("field %q is not a string", field)
	}
	return s, nil
}

func extractKey(m map[string]any, field string) (string, error) {
	var cur any = m
	for _, part := range strings.Split(field, ".") {
		obj, ok := cur.(map[string]any)
		if !ok {
			return "", fmt.Errorf("key field %q missing", field)
		}
		v, ok := obj[part]
		if !ok {
			return "", fmt.Errorf("key field %q missing", field)
		}
		cur = v
	}
	switch t := cur.(type) {
	case string:
		if t == "" {
			return "", fmt.Errorf("key field %q is empty", field)
		}
		return t, nil
	case json.Number:
		return t.String(), nil
	case bool:
		if t {
			return "true", nil
		}
		return "false", nil
	case nil:
		return "", fmt.Errorf("key field %q is null", field)
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return "", err
		}
		return string(b), nil
	}
}

// applyFilter mirrors the registered filter functions independently.
func applyFilter(fn string, payload map[string]any) (bool, error) {
	switch fn {
	case "amount_ge_100000":
		amount, err := intField(payload, "amount_paise")
		if err != nil {
			return false, err
		}
		return amount >= 100000, nil
	case "accept_all":
		return true, nil
	default:
		return false, fmt.Errorf("oracle does not know filter %q", fn)
	}
}

// applyMap mirrors the registered map functions independently and returns the
// re-encoded payload (maps stay consistent with the engine's operator behavior).
func applyMap(fn string, payload map[string]any) ([]byte, map[string]any, error) {
	switch fn {
	case "identity":
		return nil, payload, nil
	case "normalize_product":
		product, err := stringField(payload, "product")
		if err != nil {
			return nil, nil, err
		}
		norm := strings.TrimSpace(product)
		if norm == "" {
			return nil, nil, errors.New("empty product")
		}
		payload["product"] = norm
	case "add_fee_paise":
		amount, err := intField(payload, "amount_paise")
		if err != nil {
			return nil, nil, err
		}
		payload["fee_paise"] = amount / 100
	default:
		return nil, nil, fmt.Errorf("oracle does not know map %q", fn)
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return nil, nil, err
	}
	return b, payload, nil
}

// walkLinear walks backward from a node through filter/map/keyBy operators to its source.
func walkLinear(spec *graph.JobSpec, startNode string) (graph.SourceSpec, []ChainOp, error) {
	ops := map[string]graph.OperatorSpec{}
	for _, op := range spec.Operators {
		ops[op.ID] = op
	}
	srcs := map[string]graph.SourceSpec{}
	for _, s := range spec.Sources {
		srcs[s.ID] = s
	}
	var chain []ChainOp
	node := startNode
	for {
		if src, ok := srcs[node]; ok {
			// reverse chain
			for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
				chain[i], chain[j] = chain[j], chain[i]
			}
			return src, chain, nil
		}
		op, ok := ops[node]
		if !ok {
			return graph.SourceSpec{}, nil, fmt.Errorf("oracle: node %q not found", node)
		}
		switch op.Type {
		case "filter", "map":
			chain = append(chain, ChainOp{Type: op.Type, Fn: op.Fn, OperatorID: op.ID})
			node = op.Input
		case "keyBy":
			chain = append(chain, ChainOp{Type: "keyBy", KeyField: op.Field, OperatorID: op.ID})
			node = op.Input
		default:
			return graph.SourceSpec{}, nil, fmt.Errorf("oracle: cannot walk through operator %q of type %s", op.ID, op.Type)
		}
	}
}

// applyChain runs filter/map/keyBy ops on one event. Returns (event, keep).
func applyChain(chain []ChainOp, ev *oeEvent) (*oeEvent, bool) {
	for _, op := range chain {
		switch op.Type {
		case "filter":
			keep, err := applyFilter(op.Fn, ev.Payload)
			if err != nil || !keep {
				return nil, false
			}
		case "map":
			raw, newPayload, err := applyMap(op.Fn, ev.Payload)
			if err != nil {
				return nil, false
			}
			if raw != nil {
				ev.PayloadRaw = raw
				ev.Payload = newPayload
			}
		case "keyBy":
			key, err := extractKey(ev.Payload, op.KeyField)
			if err != nil {
				return nil, false
			}
			ev.Key = key
		}
	}
	return ev, true
}

func chainKeyField(chain []ChainOp) string {
	field := ""
	for _, op := range chain {
		if op.Type == "keyBy" {
			field = op.KeyField
		}
	}
	return field
}
