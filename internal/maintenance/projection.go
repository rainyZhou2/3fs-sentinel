package maintenance

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
)

type roleEvaluator func([]model.Action) (model.AnalysisBundle, string, error)

type RoleProjection struct {
	Order            string                   `json:"order"`
	Status           string                   `json:"status"`
	ChangedPositions int                      `json:"changedPositions"`
	Hash             string                   `json:"projectionHash,omitempty"`
	Checks           []model.FeasibilityCheck `json:"checks,omitempty"`
	ReadChanges      []ReadChange             `json:"readChanges,omitempty"`
	Secondary        *RoleStress              `json:"secondary,omitempty"`
}

type RoleStress struct {
	model.ImpactChange
	Node     string                   `json:"node"`
	Hash     string                   `json:"hash"`
	Feasible bool                     `json:"feasibleByModel"`
	Checks   []model.FeasibilityCheck `json:"checks"`
}

type ReadChange struct {
	BeforeWrite *float64 `json:"originalPeakWriteBps,omitempty"`
	AfterWrite  *float64 `json:"candidatePeakWriteBps,omitempty"`
	BeforeUtil  *float64 `json:"originalPeakUtilization,omitempty"`
	AfterUtil   *float64 `json:"candidatePeakUtilization,omitempty"`
	Model       string   `json:"model"`
	Before      *float64 `json:"originalPeakReadBps,omitempty"`
	After       *float64 `json:"candidatePeakReadBps,omitempty"`
	Delta       *float64 `json:"deltaPeakReadBps,omitempty"`
}

// Compare the same outage on the same chain membership. The simulator
// supplies the per-model loads, including background and recovery traffic.
func readChanges(before, after *model.RedirectionResult) []ReadChange {
	var changes []ReadChange
	if before == nil || after == nil {
		return changes
	}
	for _, original := range before.Models {
		prev := simulator.Peak(original)
		change := ReadChange{Model: original.Model, Before: prev.Read, BeforeWrite: prev.Write, BeforeUtil: prev.Utilization}
		for _, candidate := range after.Models {
			if candidate.Model != original.Model {
				continue
			}
			next := simulator.Peak(candidate)
			change.After, change.AfterWrite, change.AfterUtil = next.Read, next.Write, next.Utilization
			if change.Before != nil && change.After != nil {
				delta := *change.After - *change.Before
				change.Delta = &delta
			}
			break
		}
		changes = append(changes, change)
	}
	return changes
}

func projectRolePlan(g *graph.Graph, r Request, b model.AnalysisBundle, plan []model.Chain, index int, evaluate roleEvaluator, out *Schedule) (RoleProjection, error) {
	result := RoleProjection{Order: "swap", Status: "BudgetExhausted"}
	if index != 0 {
		result.Order = "alternate"
	}
	for _, c := range plan {
		current, _ := g.Chain(c.ID)
		for i, id := range c.OrderedTargetIDs {
			if current.OrderedTargetIDs[i] != id {
				result.ChangedPositions++
			}
		}
	}
	if out.Evaluations >= r.MaxEvaluations {
		return result, nil
	}
	actions := []model.Action{{Type: model.EvaluateChainCandidate, CandidateChains: plan}, {Type: model.FailNode, ResourceID: b.Maintenance.Nodes[0]}}
	projection, h, err := evaluate(actions)
	if err != nil {
		return result, err
	}
	result.Hash, result.Checks = h, projection.Checks
	result.ReadChanges = readChanges(b.Candidate.Redirection, projection.Candidate.Redirection)
	if !projection.FeasibleByModel {
		result.Status = "ProjectionBlocked"
		return result, nil
	}
	if r.Secondary != "" {
		if out.Evaluations >= r.MaxEvaluations {
			return result, nil
		}
		stress, digest, err := evaluate(append(actions, model.Action{Type: model.FailNode, ResourceID: r.Secondary}))
		if err != nil {
			return result, err
		}
		result.Secondary = &RoleStress{ImpactChange: simulator.ImpactChange(projection.Candidate, stress.Candidate), Node: r.Secondary, Hash: digest, Feasible: stress.FeasibleByModel, Checks: stress.Checks}
		if !stress.FeasibleByModel {
			result.Status = "SecondaryBlocked"
			return result, nil
		}
	}
	result.Status = "RequiresObservedPlacement"
	return result, nil
}
