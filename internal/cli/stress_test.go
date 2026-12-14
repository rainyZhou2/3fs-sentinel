package cli

import (
	"bytes"
	"encoding/json"
	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"testing"
	"time"
)

func TestRejectUnmappedStress(t *testing.T) {
	s := batchSnapshot(t, time.Now().UTC().Truncate(time.Second))
	s.Chains = s.Chains[:1]
	s.ChainTables[0].ChainIDs = s.ChainTables[0].ChainIDs[:1]
	dir := writeLabSnapshot(t, s)
	data := runCLI(t, 10, "plan", "schedule", "--input", dir, "--node", "b", "--secondary-node", "e")
	var schedule maintenance.Schedule
	if err := json.Unmarshal(data, &schedule); err != nil {
		t.Fatal(err)
	}
	if schedule.Complete || len(schedule.Batches) > 0 || len(schedule.Blocked) != 1 || schedule.Blocked[0].Secondary == nil || schedule.Blocked[0].Secondary.Feasible {
		t.Fatalf("unmapped stress passed %s", data)
	}
	for _, actions := range []string{
		`[{"type":"FailNode","resourceId":"e"}]`,
		`[{"type":"EvaluateMaintenanceBatch","nodeIDs":["b"],"secondaryNodeID":"e"}]`,
		`[{"type":"EvaluateMaintenance","resourceId":"b"},{"type":"FailNode","resourceId":"e"}]`,
	} {
		out := runCLI(t, 10, "plan", "simulate", "--input", dir, "--actions", writePlan(t, actions))
		var a model.AnalysisBundle
		if err := json.Unmarshal(out, &a); err != nil || a.FeasibleByModel || !bytes.Contains(out, []byte("UnmappedFailureResource")) {
			t.Fatalf("unmapped failure not explained: %s", out)
		}
	}
}
func TestStressContribution(t *testing.T) {
	s := batchSnapshot(t, time.Now().UTC())
	out := runCLI(t, 0, "plan", "schedule", "--input", writeLabSnapshot(t, s), "--node", "b", "--secondary-node", "e")
	for _, want := range []string{`"additionalChains": 1`, `"additionalTargets": 1`, `"peakReadBps"`, `"peakWriteBps"`} {
		if !bytes.Contains(out, []byte(want)) {
			t.Errorf("missing %s", want)
		}
	}
}
