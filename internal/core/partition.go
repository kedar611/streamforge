package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

// StableHash64 is FNV-1a 64-bit over raw bytes. Go's randomized map hashing is
// never used for partitioning (Blueprint Page 09).
func StableHash64(data []byte) uint64 {
	h := uint64(fnvOffset64)
	for _, b := range data {
		h ^= uint64(b)
		h *= fnvPrime64
	}
	return h
}

// StableHashString hashes a canonical key string.
func StableHashString(s string) uint64 {
	return StableHash64([]byte(s))
}

// PartitionForKey maps a canonical key to a stable task index in [0, parallelism).
func PartitionForKey(key string, parallelism int) int {
	if parallelism <= 1 {
		return 0
	}
	return int(StableHashString(key) % uint64(parallelism))
}

// CanonicalKeyValue renders a decoded JSON value as a canonical UTF-8 key.
func CanonicalKeyValue(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case json.Number:
		return t.String()
	case bool:
		if t {
			return "true"
		}
		return "false"
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return ""
		}
		return string(b)
	}
}

// DecodePayload decodes a JSON object payload preserving integer precision (json.Number).
func DecodePayload(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("decode payload: %w", err)
	}
	if m == nil {
		return nil, errors.New("payload is not a JSON object")
	}
	return m, nil
}

// EncodePayload marshals a payload map. encoding/json sorts map keys deterministically.
func EncodePayload(m map[string]any) ([]byte, error) {
	return json.Marshal(m)
}

// IntField extracts an integer field from a decoded payload.
func IntField(m map[string]any, field string) (int64, error) {
	if field == "" {
		field = "amount_paise"
	}
	v, ok := m[field]
	if !ok {
		return 0, fmt.Errorf("missing field %q", field)
	}
	switch t := v.(type) {
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i, nil
		}
		return 0, fmt.Errorf("field %q is not an integer", field)
	case int64:
		return t, nil
	case int:
		return int64(t), nil
	case float64:
		if t == float64(int64(t)) {
			return int64(t), nil
		}
		return 0, fmt.Errorf("field %q is not an integer", field)
	default:
		return 0, fmt.Errorf("field %q is not an integer", field)
	}
}

// StringField extracts a string field from a decoded payload.
func StringField(m map[string]any, field string) (string, error) {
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

// ExtractKeyField extracts a (possibly dot-nested) payload field and canonicalizes it
// as a stable partition key. It never modifies the payload.
func ExtractKeyField(payload []byte, field string) (string, error) {
	if field == "" {
		return "", errors.New("key field is empty")
	}
	m, err := DecodePayload(payload)
	if err != nil {
		return "", err
	}
	var cur any = m
	for _, part := range strings.Split(field, ".") {
		obj, ok := cur.(map[string]any)
		if !ok {
			return "", fmt.Errorf("key field %q not found", field)
		}
		v, ok := obj[part]
		if !ok {
			return "", fmt.Errorf("key field %q not found", field)
		}
		cur = v
	}
	key := CanonicalKeyValue(cur)
	if cur == nil {
		return "", fmt.Errorf("key field %q is null", field)
	}
	if key == "" {
		return "", fmt.Errorf("key field %q is empty", field)
	}
	return key, nil
}
