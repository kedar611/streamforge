// Package source implements the deterministic fixture generator and the replayable
// partitioned JSONL file source (Blueprint Pages 03, 10 and 19).
package source

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// RawEvent is one JSONL line in a source partition file.
type RawEvent struct {
	EventTimeMs int64          `json:"event_time_ms"`
	Key         string         `json:"key,omitempty"`
	Payload     map[string]any `json:"payload"`
}

// WritePartitionFiles writes per-partition JSONL files named <prefix>-<p>.jsonl.
// Each line is a complete JSON object terminated by a newline.
func WritePartitionFiles(dir, prefix string, perPartition [][]RawEvent) ([]string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	paths := make([]string, 0, len(perPartition))
	for p, events := range perPartition {
		path := filepath.Join(dir, fmt.Sprintf("%s-%d.jsonl", prefix, p))
		var sb strings.Builder
		for _, ev := range events {
			b, err := json.Marshal(ev)
			if err != nil {
				return nil, err
			}
			sb.Write(b)
			sb.WriteByte('\n')
		}
		if err := os.WriteFile(path, []byte(sb.String()), 0o644); err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}
	return paths, nil
}

// splitmix64 is a small deterministic PRNG so fixtures are reproducible across Go versions.
type rng struct {
	state uint64
}

func newRNG(seed int64) *rng {
	return &rng{state: uint64(seed) + 0x9e3779b97f4a7c15}
}

func (r *rng) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *rng) intn(n int64) int64 {
	if n <= 0 {
		return 0
	}
	return int64(r.next() % uint64(n))
}

func (r *rng) float64() float64 {
	return float64(r.next()>>11) / float64(1<<53)
}

type product struct {
	name   string
	paise  int64
	weight int64
}

var catalog = []product{
	{"Laptop", 5000000, 10},
	{"Phone", 2000000, 20},
	{"Monitor", 3000000, 10},
	{"Keyboard", 150000, 20},
	{"Headset", 200000, 20},
	{"Mouse", 50000, 20},
}

func pickProduct(r *rng) product {
	total := int64(0)
	for _, p := range catalog {
		total += p.weight
	}
	roll := r.intn(total)
	for _, p := range catalog {
		if roll < p.weight {
			return p
		}
		roll -= p.weight
	}
	return catalog[0]
}

// GenerateOptions controls deterministic order/payment fixture generation.
type GenerateOptions struct {
	OutDir        string
	Orders        int
	Payments      int // 0 means no payments file is created
	Partitions    int
	Seed          int64
	StartTimeMs   int64
	EventIntervalMs int64
	OutOfOrderMs  int64 // jitter bound for event timestamps (shuffled arrival under this bound)
	PaymentRatio  float64
	JoinIntervalMs int64 // payments outside this interval are generated as non-matching
}

// DefaultGenerateOptions returns sensible defaults for the e-commerce demo.
func DefaultGenerateOptions() GenerateOptions {
	return GenerateOptions{
		OutDir:          "examples/data",
		Orders:          120,
		Payments:        0,
		Partitions:      3,
		Seed:            42,
		StartTimeMs:     1767261600000, // 2026-01-01T10:00:00Z
		EventIntervalMs: 100,
		OutOfOrderMs:    0,
		PaymentRatio:    0.8,
		JoinIntervalMs:  120000,
	}
}

// GenerateOrdersPayments writes deterministic orders-<p>.jsonl and payments-<p>.jsonl files.
func GenerateOrdersPayments(opts GenerateOptions) ([]string, error) {
	if opts.Partitions <= 0 {
		opts.Partitions = 1
	}
	if opts.EventIntervalMs <= 0 {
		opts.EventIntervalMs = 100
	}
	if opts.PaymentRatio <= 0 || opts.PaymentRatio > 1 {
		opts.PaymentRatio = 0.8
	}
	if opts.JoinIntervalMs <= 0 {
		opts.JoinIntervalMs = 120000
	}
	r := newRNG(opts.Seed)
	orderTimes := make([]int64, opts.Orders)
	orderAmounts := make([]int64, opts.Orders)
	orderParts := make([][]RawEvent, opts.Partitions)
	for i := 0; i < opts.Orders; i++ {
		base := opts.StartTimeMs + int64(i)*opts.EventIntervalMs
		ts := base
		if opts.OutOfOrderMs > 0 {
			ts += r.intn(2*opts.OutOfOrderMs+1) - opts.OutOfOrderMs
		}
		prod := pickProduct(r)
		qty := int64(1)
		if r.intn(10) == 0 {
			qty = 2
		}
		amount := prod.paise * qty
		orderID := fmt.Sprintf("ord-%06d", i+1)
		orderTimes[i] = ts
		orderAmounts[i] = amount
		ev := RawEvent{
			EventTimeMs: ts,
			Payload: map[string]any{
				"order_id":     orderID,
				"product":      prod.name,
				"amount_paise": amount,
				"customer_id":  fmt.Sprintf("cust-%03d", r.intn(50)+1),
			},
		}
		p := i % opts.Partitions
		orderParts[p] = append(orderParts[p], ev)
	}
	var paths []string
	orderPaths, err := WritePartitionFiles(opts.OutDir, "orders", orderParts)
	if err != nil {
		return nil, err
	}
	paths = append(paths, orderPaths...)

	if opts.Payments > 0 && opts.Orders > 0 {
		payParts := make([][]RawEvent, opts.Partitions)
		for i := 0; i < opts.Payments; i++ {
			r2 := newRNG(opts.Seed*31 + int64(i))
			orderIdx := int(r2.intn(int64(opts.Orders)))
			if r2.float64() > opts.PaymentRatio {
				continue
			}
			diff := r2.intn(opts.JoinIntervalMs) // 0..interval: matching
			if r2.intn(10) == 0 {
				diff = opts.JoinIntervalMs + r2.intn(120000) + 1 // outside interval: non-matching
			}
			if r2.intn(2) == 0 {
				diff = -diff
			}
			ts := orderTimes[orderIdx] + diff
			payID := fmt.Sprintf("pay-%06d", i+1)
			ev := RawEvent{
				EventTimeMs: ts,
				Payload: map[string]any{
					"payment_id":   payID,
					"order_id":     fmt.Sprintf("ord-%06d", orderIdx+1),
					"amount_paise": orderAmounts[orderIdx],
					"method":       []string{"upi", "card", "netbanking"}[r2.intn(3)],
				},
			}
			p := i % opts.Partitions
			payParts[p] = append(payParts[p], ev)
		}
		payPaths, err := WritePartitionFiles(opts.OutDir, "payments", payParts)
		if err != nil {
			return nil, err
		}
		paths = append(paths, payPaths...)
	}
	return paths, nil
}
