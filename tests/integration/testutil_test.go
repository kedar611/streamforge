package integration

import (
	"encoding/json"
	"os"
)

func jsonUnmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func appendNoNewline(t testingT, path, text string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	if _, err := f.WriteString(text); err != nil {
		t.Fatalf("append %s: %v", path, err)
	}
}

type testingT interface {
	Helper()
	Fatalf(format string, args ...any)
}
