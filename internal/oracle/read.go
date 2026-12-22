package oracle

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/streamforge/streamforge/internal/graph"
)

// OOO bound for the oracle simulation: the job config must supply out_of_order_ms.
const noWatermark int64 = -1 << 63
const terminalWatermark int64 = 1<<63 - 1

type partitionFeed struct {
	sourceID string
	source   graph.SourceSpec
	partition int32
	events   []*oeEvent
	next     int
	maxSeen  int64
	wm       int64
	finished bool
}

func (p *partitionFeed) currentWM() int64 {
	if p.finished {
		return terminalWatermark
	}
	return p.wm
}

// advanceWM applies the per-partition rule: max(prev, maxSeen - outOfOrderBound).
func (p *partitionFeed) advanceWM(ts int64) int64 {
	if p.finished {
		return terminalWatermark
	}
	if ts > p.maxSeen {
		p.maxSeen = ts
	}
	if p.maxSeen != noWatermark {
		cand := p.maxSeen - p.source.OutOfOrderMs
		if p.wm == noWatermark || cand > p.wm {
			p.wm = cand
		}
	}
	return p.wm
}

// loadSourcePartitions independently reads all partition files of a source.
func loadSourcePartitions(spec *graph.JobSpec, src graph.SourceSpec) ([]*partitionFeed, error) {
	var feeds []*partitionFeed
	for p := 0; p < src.Partitions; p++ {
		path := filepath.Join(src.Path, fmt.Sprintf("%s-%d.jsonl", src.Prefix, p))
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("oracle: read %s: %w", path, err)
		}
		pf := &partitionFeed{sourceID: src.ID, source: src, partition: int32(p), maxSeen: noWatermark, wm: noWatermark}
		pos := int64(0)
		for pos < int64(len(data)) {
			idx := bytes.IndexByte(data[pos:], '\n')
			if idx < 0 {
				break // incomplete trailing line is not consumed
			}
			lineStart := pos
			line := data[pos : pos+int64(idx)+1]
			pos += int64(idx) + 1
			ev, ok := parseOracleLine(src.ID, int32(p), lineStart, line, src.RequiredFields, src.MaxRecordBytes)
			if !ok {
				continue
			}
			pf.events = append(pf.events, ev)
		}
		feeds = append(feeds, pf)
	}
	return feeds, nil
}

// parseOracleLine independently parses a source line with the same reject policy as the engine.
func parseOracleLine(sourceID string, partition int32, lineStart int64, line []byte, required []string, maxRecordBytes int) (*oeEvent, bool) {
	trimmed := bytes.TrimRight(line, "\r\n")
	if maxRecordBytes > 0 && len(trimmed) > maxRecordBytes {
		return nil, false
	}
	var raw struct {
		EventTimeMs *int64          `json:"event_time_ms"`
		Key         string          `json:"key"`
		Payload     json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, false
	}
	if raw.EventTimeMs == nil || *raw.EventTimeMs <= 0 || len(raw.Payload) == 0 {
		return nil, false
	}
	payload, err := decodeObj(raw.Payload)
	if err != nil {
		return nil, false
	}
	for _, f := range required {
		v, ok := payload[f]
		if !ok || v == nil {
			return nil, false
		}
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw.Payload); err != nil {
		return nil, false
	}
	return &oeEvent{
		ID:          fmt.Sprintf("%s:%d:%d", sourceID, partition, lineStart),
		Key:         raw.Key,
		EventTimeMs: *raw.EventTimeMs,
		PayloadRaw:  compact.Bytes(),
		Payload:     payload,
		Source:      sourceID,
		Partition:   partition,
		Offset:      lineStart,
	}, true
}

// combinedWatermark returns the minimum over all active partitions.
func combinedWatermark(feeds []*partitionFeed) int64 {
	if len(feeds) == 0 {
		return noWatermark
	}
	min := feeds[0].currentWM()
	for _, f := range feeds[1:] {
		if v := f.currentWM(); v < min {
			min = v
		}
	}
	return min
}

// interleavedIndices returns round-robin indices across partitions for deterministic scheduling.
func interleavedFeeds(feeds []*partitionFeed) []int {
	maxLen := 0
	for _, f := range feeds {
		if len(f.events) > maxLen {
			maxLen = len(f.events)
		}
	}
	order := make([]int, 0, len(feeds)*maxLen)
	for round := 0; round < maxLen; round++ {
		for i, f := range feeds {
			if round < len(f.events) {
				order = append(order, i)
			}
		}
	}
	return order
}
