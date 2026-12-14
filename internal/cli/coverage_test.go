package cli

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestSharedOutsideBatchBlocksIncompleteCoverage(t *testing.T) {
	s := batchSnapshot(t, time.Now().Add(-time.Second))
	c := s.Chains[1]
	c.ID = "shared-unaffected"
	s.Chains = append(s.Chains, c)
	s.ChainTables[0].ChainIDs = append(s.ChainTables[0].ChainIDs, c.ID)
	dir := writeLabSnapshot(t, s)
	var report struct {
		Ready                      bool
		Positions, UsablePositions int
	}
	if err := json.Unmarshal(runCLI(t, 10, "doctor", "--input", dir), &report); err != nil {
		t.Fatal(err)
	}
	t.Logf("doctor: %+v", report)
	blocked := runCLI(t, 10, "plan", "schedule", "--input", dir, "--node", "b")
	if !strings.Contains(string(blocked), "IncompletePositionCoverage") {
		t.Fatal(string(blocked))
	}
}
