package simulator_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestSelectedModelsChangeOutcome(t *testing.T) {
	s, in := fixture(t)
	s.Metrics[0].ReadBPS = rate(65)
	s.Metrics[2].ReadBPS = rate(5)
	in.Actions = []model.Action{{Type: model.FailNode, ResourceID: "b"}}
	for _, names := range [][]string{{"uniform"}, {"proportional"}, {"uniform", "proportional"}} {
		in.Policy.RedistributionModels = names
		var err error
		in.PolicyHash, err = model.CanonicalHash(in.Policy)
		if err != nil {
			t.Fatal(err)
		}
		a := simulate(t, s, in)
		var got []string
		for _, m := range a.Candidate.Redirection.Models {
			got = append(got, m.Model)
		}
		if !slices.Equal(got, names) || a.FeasibleByModel != (!slices.Contains(names, "proportional")) {
			t.Errorf("policy %v got %v, feasible %v", names, got, a.FeasibleByModel)
		}
		if len(names) == 1 && strings.Contains(strings.Join(a.Limitations, " "), "proportional and uniform") {
			t.Error("reported unselected model")
		}
	}
	in.Policy.RedistributionModels = nil
	if in.Policy.Validate() == nil {
		t.Error("empty model selection accepted")
	}
}

func TestMaintenanceStagesAndBaseline(t *testing.T) {
	s, in := fixture(t)
	in.Actions = []model.Action{{Type: model.EvaluateMaintenance, ResourceID: "b"}}
	a := simulate(t, s, in)
	if a.Maintenance == nil || len(a.Maintenance.Stages) != 4 {
		t.Fatal(a.Maintenance)
	}
	for i, name := range []string{"Preflight", "DrainReadiness", "OfflineProjection", "Rejoin"} {
		want := "Pass"
		if name == "Rejoin" {
			want = "RequiresObservation"
		}
		if stage := a.Maintenance.Stages[i]; stage.Name != name || stage.Status != want {
			t.Fatalf("unexpected stage %+v", stage)
		}
	}
	mixed := in
	mixed.Actions = append(slices.Clone(in.Actions), model.Action{Type: model.SetTargetState, TargetID: "b", State: model.Serving})
	if b := simulate(t, s, mixed); b.FeasibleByModel || !slices.Contains(b.Maintenance.Stages[1].Reasons, "MaintenanceRequiresObservedPlacement") {
		t.Fatal("synthetic rejoin cleared maintenance")
	}
	s.Metrics[1].ReadBPS = rate(85)
	if b := simulate(t, s, in); b.FeasibleByModel {
		t.Error("maintenance concealed pre-existing hotspot")
	}
	in.Actions = []model.Action{{Type: model.FailNode, ResourceID: "b"}}
	if b := simulate(t, s, in); !b.FeasibleByModel {
		t.Error("unexpected baseline gate on fault projection")
	}
}
