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
