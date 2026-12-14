package cli

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func batchSnapshot(t *testing.T, at time.Time) *model.ClusterSnapshot {
	t.Helper()
	s := healthySnapshot(t, at)
	for i, id := range []string{"d", "e", "f"} {
		n, tt, m := s.Nodes[i], s.Targets[i], s.Metrics[i]
		n.ID, n.Rack = id, id
		tt.ID, tt.NodeID, tt.PhysicalDevice = id, id, id
		m.TargetID = id
		s.Nodes = append(s.Nodes, n)
		s.Targets = append(s.Targets, tt)
		s.Metrics = append(s.Metrics, m)
	}
	c := s.Chains[0]
	c.ID = "chain2"
	c.OrderedTargetIDs = []string{"d", "e", "f"}
	s.Chains = append(s.Chains, c)
	s.ChainTables[0].ChainIDs = append(s.ChainTables[0].ChainIDs, c.ID)
	return s
}

func TestMaintenanceScheduleCLI(t *testing.T) {
	s := batchSnapshot(t, time.Now())
	dir := writeLabSnapshot(t, s)
	run := func(code int, args ...string) []byte {
		return runCLI(t, code, append([]string{"plan", "schedule", "--input", dir}, args...)...)
	}
	first := run(0, "--node", "e", "--node", "b", "--max-batch", "2")
	var schedule struct {
		Complete bool
		Batches  []struct {
			Nodes          []string
			AffectedChains int
			Actions        []model.Action
			SimulationHash string
		}
	}
	if err := json.Unmarshal(first, &schedule); err != nil || !schedule.Complete || len(schedule.Batches) != 1 || strings.Join(schedule.Batches[0].Nodes, ",") != "b,e" || schedule.Batches[0].AffectedChains != 2 || schedule.Batches[0].SimulationHash == "" {
		t.Fatal(err, string(first))
	}
	actions, err := json.Marshal(schedule.Batches[0].Actions)
	if err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(t.TempDir(), "analysis")
	runCLI(t, 0, "plan", "simulate", "--input", dir, "--actions", writePlan(t, string(actions)), "-o", output)
	if out := runCLI(t, 0, "plan", "replay", "--input", dir, "--analysis", output); !bytes.Contains(out, []byte(schedule.Batches[0].SimulationHash)) {
		t.Fatal(string(out))
	}
	if !bytes.Equal(first, run(0, "--node", "b", "--node", "e", "--max-batch", "2")) {
		t.Error("order-dependent schedule")
	}
	if out := run(10, "--node", "a"); !bytes.Contains(out, []byte("HeadOrTailRoleRisk")) || !bytes.Contains(out, []byte("roleAlternative")) || !bytes.Contains(out, []byte("RequiresObservedPlacement")) || !bytes.Contains(out, []byte("projectionHash")) {
		t.Fatal(string(out))
	}
	run(10, "--node", "b", "--secondary-node", "a")
	if out := run(0, "--node", "b", "--secondary-node", "e"); !bytes.Contains(out, []byte(`"feasibleByModel": true`)) {
		t.Fatal(string(out))
	}
	if out := run(10, "--node", "a", "--max-evaluations", "1"); !bytes.Contains(out, []byte("BudgetExhausted")) {
		t.Fatal(string(out))
	}
	run(10, "--node", "e", "--node", "b", "--max-evaluations", "1")
	run(2, "--node", "b", "--node", "b")
	run(2, "--node", "b", "--secondary-node", "b")
	run(2, "--node", "z")
	run(2, "--node", "b", "--max-batch", "0")
}

func TestMaintenanceConflictAndRejoin(t *testing.T) {
	at := time.Now().UTC().Truncate(time.Second)
	before := batchSnapshot(t, at.Add(-2*time.Minute))
	before.Chains[0].OrderedTargetIDs = []string{"a", "b", "e", "c"}
	before.Chains = before.Chains[:1]
	before.ChainTables[0].ChainIDs = before.ChainTables[0].ChainIDs[:1]
	dir := writeLabSnapshot(t, before)
	out := runCLI(t, 0, "plan", "schedule", "--input", dir, "--node", "b", "--node", "e", "--max-batch", "2")
	if strings.Count(string(out), `"simulationHash"`) != 2 || !bytes.Contains(out, []byte("SharedMaintenanceChain")) {
		t.Fatal(string(out))
	}
	check := func(code int, after *model.ClusterSnapshot) []byte {
		return runCLI(t, code, "plan", "verify-rejoin", "--input", dir, "--after", writeLabSnapshot(t, after), "--node", "b")
	}
	post := batchSnapshot(t, at)
	post.Chains = post.Chains[:1]
	post.Chains[0].OrderedTargetIDs = before.Chains[0].OrderedTargetIDs
	post.ChainTables[0].ChainIDs = post.ChainTables[0].ChainIDs[:1]
	if out := check(0, post); !bytes.Contains(out, []byte(`"rejoined": true`)) {
		t.Fatal(string(out))
	}
	drift := post.Clone()
	drift.Targets[1].PhysicalDevice = "new"
	check(10, drift)
	drift = post.Clone()
	drift.ChainTables[0].Version = "99"
	check(10, drift)
	drift = post.Clone()
	drift.ClusterID = "another"
	check(4, drift)
	post.Chains[0].Version = "2"
	check(10, post)
	post.Chains[0].Version = "1"
	post.Targets[1].State = model.Syncing
	post.Targets[1].RawPublicState = "SYNCING"
	check(10, post)
	check(4, before)
}

func TestMaintenanceBatchReview(t *testing.T) {
	s := batchSnapshot(t, time.Now().UTC().Truncate(time.Second))
	dir := writeLabSnapshot(t, s)
	args := []string{"plan", "schedule", "--input", dir, "--node", "b", "--secondary-node", "e"}
	schedule := runCLI(t, 0, args...)
	generate := func(data []byte, code int) []byte {
		return runCLI(t, code, "plan", "batch", "--input", dir, "--schedule", writePlan(t, string(data)), "--name", "wave-one", "--batch", "1")
	}
	cr := generate(schedule, 0)
	if !bytes.Contains(cr, []byte("EvaluateMaintenanceBatch")) || !bytes.Contains(cr, []byte("secondaryNodeID")) {
		t.Fatalf("missing stress %s", cr)
	}
	analysis := filepath.Join(t.TempDir(), "analysis")
	out := runCLI(t, 0, "plan", "simulate", "--input", dir, "-f", writePlan(t, string(cr)), "-o", analysis)
	if !bytes.Contains(out, []byte("secondaryProjection")) {
		t.Fatal(string(out))
	}
	runCLI(t, 0, "plan", "replay", "--input", dir, "--analysis", analysis)
	generate(bytes.Replace(schedule, []byte(`"node": "e"`), []byte(`"node": "a"`), 1), 4)
	bad := bytes.Replace(cr, []byte(`"secondaryNodeID": "e"`), []byte(`"secondaryNodeID": "a"`), 1)
	runCLI(t, 10, "plan", "simulate", "--input", dir, "-f", writePlan(t, string(bad)))
}
