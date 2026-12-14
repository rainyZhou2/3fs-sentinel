package simulator

import (
	"context"
	"errors"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

// Diagnose applies the same checks to the unchanged baseline, without publishing a plan.
func Diagnose(ctx context.Context, g *graph.Graph, p model.Policy) ([]model.FeasibilityCheck, error) {
	runner := analyzer.Runner{}
	result, err := runner.Run(ctx, g, p, nil)
	var budget *recovery.BudgetError
	if errors.As(err, &budget) {
		result, err = runner.ObserveTopology(ctx, g, p)
	}
	if err != nil {
		return nil, err
	}
	b := model.AnalysisBundle{Input: model.SimulationInput{Policy: p}, Candidate: result}
	assess(&b, g, g)
	if budget != nil {
		for i, c := range b.Checks {
			switch c.Dimension {
			case "Recovery", "Traffic":
				b.Checks[i].Status = "Unknown"
				b.Checks[i].Reasons = append(b.Checks[i].Reasons, budget.Reason)
			}
		}
	}
	return b.Checks, nil
}
