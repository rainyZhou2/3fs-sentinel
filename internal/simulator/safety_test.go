package simulator_test

import (
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestAdditionalEvidence(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*model.ClusterSnapshot)
	}{
		{"missing background", func(s *model.ClusterSnapshot) { s.Metrics[0].BackgroundRead = nil }},
		{"unaffected hotspot", func(s *model.ClusterSnapshot) { s.Metrics[4].WriteBPS = rate(100) }},
		{"unavailable node", func(s *model.ClusterSnapshot) { s.Nodes[0].Status = "Unknown" }},
		{"inconsistent normalization", func(s *model.ClusterSnapshot) { s.Targets[0].RawPublicState = "UNSUPPORTED" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			s, in := fixture(t)
			test.change(s)
			in.Actions = []model.Action{{Type: model.FailNode, ResourceID: "b"}}
			if a := simulate(t, s, in); a.FeasibleByModel {
				t.Error("missing evidence yielded feasible result")
			}
		})
	}
}

func TestActionBinding(t *testing.T) {
	_, in := fixture(t)
	for _, invalid := range []func(*model.SimulationInput){
		func(in *model.SimulationInput) { in.SnapshotHash = "sha256:00" },
		func(in *model.SimulationInput) { in.Policy.Name = "changed" },
		func(in *model.SimulationInput) { in.SimulatorVersion = "other" },
		func(in *model.SimulationInput) { in.Actions = make([]model.Action, 257) },
	} {
		other := in
		invalid(&other)
		if other.Validate() == nil {
			t.Error("invalid input accepted")
		}
	}
}
