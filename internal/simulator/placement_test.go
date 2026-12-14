package simulator_test

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"reflect"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/optimizer"
)

func TestPlacement(t *testing.T) {
	s, in := fixture(t)
	s.Metrics[0].ReadBPS = rate(65)
	s.Metrics[3].ReadBPS = rate(35)
	candidate := s.Chains[0]
	candidate.OrderedTargetIDs = []string{"d", "b", "c"}
	in.Actions = []model.Action{{Type: model.EvaluateChainCandidate, CandidateChains: []model.Chain{candidate}}}
	a := simulate(t, s, in)
	if a.FeasibleByModel {
		t.Fatal("moving 65 B/s to target d at 35 B/s passed")
	}
	for _, load := range a.Candidate.Loads {
		if load.TargetID == "d" && load.ProjectedReadBPS.Upper != 100 {
			t.Fatal(load)
		}
	}
}

func TestTableOptimization(t *testing.T) {
	s, in := fixture(t)
	s.Nodes[1].Rack = "ra"
	s.Nodes[4].Rack = "rd"
	optimize := func(max int) optimizer.Result {
		result, err := (optimizer.Optimizer{}).OptimizeTable(t.Context(), s, in, "t", "1", max)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	a, b := optimize(100), optimize(100)
	if !reflect.DeepEqual(a, b) || !a.Improved || a.Selected == nil || !a.Selected.Analysis.FeasibleByModel || len(a.Selected.Chains) != 2 || a.Selected.Score.Changes != 2 || a.Selected.Score.Warning != 0 {
		t.Fatalf("expected reproducible two-chain exchange, got %+v", a.Selected)
	}
	if result := optimize(1); !result.Truncated || result.Evaluated != 1 {
		t.Fatal("missed budget")
	}
	s.Metrics = nil
	if result := optimize(10); result.Improved || result.Selected != nil {
		t.Error("selected candidate with no capacity evidence")
	}
}

func TestRejectCrossTagExchange(t *testing.T) {
	s, in := fixture(t)
	s.Nodes[0].TagSetHash = "group1"
	s.Nodes[3].TagSetHash = "group2"
	c := s.Chains[0]
	c.OrderedTargetIDs = []string{"d", "b", "c"}
	in.Actions = []model.Action{{Type: model.EvaluateChainCandidate, CandidateChains: []model.Chain{c}}}
	if _, err := (simulator.Simulator{}).Simulate(t.Context(), s, in); err == nil {
		t.Fatal("tag boundary crossed")
	}
}

func TestPositionTransferAndTableBinding(t *testing.T) {
	s, in := fixture(t)
	s.Chains[0].PreferredTargetIDs = []string{"a"}
	s.Metrics[0].BackgroundRead = rate(5)
	s.Chains[1].OrderedTargetIDs[1] = "a"
	scoped := s.Metrics[0]
	scoped.ChainID = "0"
	scoped.BackgroundRead, scoped.BackgroundWrite, scoped.SafeReadBPS, scoped.SafeWriteBPS = nil, nil, nil, nil
	scoped.ReadBPS, scoped.WriteBPS = rate(15), rate(6)
	other := scoped
	other.ChainID, other.ReadBPS, other.WriteBPS = "1", rate(5), rate(4)
	s.Metrics = append(s.Metrics, scoped, other)
	moved := s.Chains[0]
	moved.OrderedTargetIDs = []string{"d", "b", "c"}
	moved.PreferredTargetIDs = []string{"d"}
	in.Actions = []model.Action{{Type: model.EvaluateChainCandidate, CandidateTables: []model.ChainTable{s.ChainTables[0]}, CandidateChains: []model.Chain{moved}}}
	a := simulate(t, s, in)
	found := map[string]float64{}
	for _, load := range a.Candidate.Loads {
		if load.ProjectedReadBPS.Known {
			found[load.TargetID] = load.ProjectedReadBPS.Upper
		}
	}
	if found["d"] != 35 || found["a"] != 10 {
		t.Fatalf("background moved with position: %v", found)
	}
	in.Actions[0].CandidateTables[0].Version = "2"
	if _, err := (simulator.Simulator{}).Simulate(t.Context(), s, in); err == nil {
		t.Fatal("accepted changed table")
	}
	in.Actions[0].CandidateTables = nil
	in.Actions[0].CandidateChains[0] = s.Chains[0]
	if _, err := (simulator.Simulator{}).Simulate(t.Context(), s, in); err == nil {
		t.Fatal("accepted no-op placement")
	}
	in.Actions[0].CandidateChains[0] = moved
	s.Metrics = nil
	if a := simulate(t, s, in); a.FeasibleByModel {
		t.Fatal("approved unmeasured move")
	}
}

func TestOptimizationRequiresKnownScopeAndBudget(t *testing.T) {
	s, in := fixture(t)
	opt := optimizer.Optimizer{}
	s.Chains[0].PreferredTargetIDs = []string{"a"}
	for _, tc := range []struct {
		id     string
		budget int
	}{{"", 1}, {"missing", 2}, {"0", 0}, {"0", optimizer.MaxEvaluationLimit + 1}} {
		if _, err := opt.Optimize(t.Context(), s, in, tc.id, tc.budget); err == nil {
			t.Fatal(tc)
		}
	}
	if _, err := opt.OptimizeTable(t.Context(), s, in, "t", "other", 1); err == nil {
		t.Fatal("unknown version")
	}
	if _, err := opt.OptimizeTable(t.Context(), nil, in, "t", "1", 1); err == nil {
		t.Fatal("missing snapshot")
	}
	r, err := opt.Optimize(t.Context(), s, in, "0", 1)
	if err != nil || !r.Truncated || r.Evaluated != 1 || r.Simulated+r.Pruned != r.Evaluated {
		t.Fatal(r, err)
	}
	in.Actions = []model.Action{{Type: model.FailNode, ResourceID: "a"}}
	if _, err := opt.Optimize(t.Context(), s, in, "0", 1); err == nil {
		t.Fatal("accepted modified baseline")
	}
}
