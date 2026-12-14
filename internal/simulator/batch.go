package simulator

import (
	"context"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

// The secondary failure is a separate counterfactual. It must never enlarge
// the set of nodes an operator is asked to take out of service.
func simulateBatch(ctx context.Context, s *model.ClusterSnapshot, in model.SimulationInput) (model.AnalysisBundle, error) {
	action := in.Actions[0]
	primary := in
	primary.Actions = make([]model.Action, 0, len(action.NodeIDs)+1)
	for _, node := range action.NodeIDs {
		primary.Actions = append(primary.Actions, model.Action{Type: model.EvaluateMaintenance, ResourceID: node})
	}
	result, err := (Simulator{}).Simulate(ctx, s, primary)
	if err != nil {
		return result, err
	}
	hash, err := model.CanonicalHash(result)
	if err != nil {
		return result, err
	}
	result.Maintenance.PrimaryHash = hash
	result.Input = in
	if secondary := action.SecondaryNodeID; secondary != "" {
		primary.Actions = append(primary.Actions, model.Action{Type: model.FailNode, ResourceID: secondary})
		stress, err := (Simulator{}).Simulate(ctx, s, primary)
		if err != nil {
			return result, err
		}
		digest, err := model.CanonicalHash(stress)
		if err != nil {
			return result, err
		}
		result.Maintenance.Secondary = &model.SecondaryProjection{ImpactChange: ImpactChange(result.Candidate, stress.Candidate), Node: secondary, Hash: digest, Feasible: stress.FeasibleByModel, Stages: stress.Maintenance.Stages, Checks: stress.Checks}
		gate := model.FeasibilityCheck{Dimension: "SecondaryFailure", Status: "Pass"}
		if !stress.FeasibleByModel {
			gate.Status = "Blocked"
			gate.Reasons = []string{"SecondaryFailureBlocked"}
			result.FeasibleByModel = false
			result.Limitations = append(result.Limitations, gate.Reasons...)
			sort.Strings(result.Limitations)
		}
		result.Checks = append(result.Checks, gate)
	}
	return result, nil
}
