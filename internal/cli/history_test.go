package cli

import (
	"bytes"
	"testing"
	"time"
)

func TestTimeline(t *testing.T) {
	old, _ := cliSnapshot(t, time.Unix(1000, 0))
	next, _ := cliSnapshot(t, time.Unix(1020, 0))
	data := runCLI(t, 0, "timeline", "--input", old, "--input", next)
	if !bytes.Contains(data, []byte("ServingReplicaReduced")) || !bytes.Contains(data, []byte("persisting")) {
		t.Fatalf("%s", data)
	}
	runCLI(t, 2, "timeline", "--input", next, "--input", old)
	runCLI(t, 2, "timeline", "--input", old, "--input", old)
}
