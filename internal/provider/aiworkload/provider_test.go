package aiworkload_test

import (
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/aiworkload"
)

func TestWorkloadSLORejectsAmbiguousInput(t *testing.T) {
	for _, field := range []string{`"sloBreached":0`, `"sloBreached":"false"`, `"sloBreached":null,"sloBreached":true`, `"SLOBreached":true`} {
		if _, err := aiworkload.Parse([]byte(`[{"id":"x","kind":"Checkpoint","windowStart":"2025-01-01T00:00:00Z","windowEnd":"2025-01-01T00:01:00Z",` + field + `}]`)); err == nil {
			t.Errorf("accepted %s", field)
		}
	}
}
