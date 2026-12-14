package optimizer

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
)

const MaxEvaluationLimit = 100000

type Candidate struct {
	Position int                  `json:"position"`
	Chain    model.Chain          `json:"chain"`
	Chains   []model.Chain        `json:"chains"`
	Analysis model.AnalysisBundle `json:"analysis"`
	Score    Score                `json:"score"`
}

type Score struct {
	Critical              int     `json:"critical"`
	Warning               int     `json:"warning"`
	LoadKnown             bool    `json:"loadKnown"`
	PeakUtilization       float64 `json:"peakUtilization"`
	PeakRedirectedReadBPS float64 `json:"peakRedirectedReadBps"`
	SharedRecoveryPairs   int     `json:"sharedRecoveryPairs"`
	Changes               int     `json:"changedPositions"`
}

type Result struct {
	ChainID       string               `json:"chainId"`
	TableID       string               `json:"tableId,omitempty"`
	TableVersion  string               `json:"tableVersion,omitempty"`
	Algorithm     string               `json:"algorithm"`
	Screened      int                  `json:"screened"`
	Pruned        int                  `json:"prunedByBound"`
	Simulated     int                  `json:"fullySimulated"`
	Evaluated     int                  `json:"evaluated"`
	Truncated     bool                 `json:"truncated"`
	Improved      bool                 `json:"improved"`
	BaselineScore Score                `json:"baselineScore"`
	Baseline      model.AnalysisBundle `json:"baseline"`
	Selected      *Candidate           `json:"selected,omitempty"`
	Limitations   []string             `json:"limitations"`
}
type Optimizer struct{ Simulator simulator.Simulator }

func (o Optimizer) Optimize(ctx context.Context, s *model.ClusterSnapshot, input model.SimulationInput, chainID string, maxEvaluations int) (Result, error) {
	if chainID == "" {
		return Result{}, fmt.Errorf("chain ID is required")
	}
	return o.optimize(ctx, s, input, Result{ChainID: chainID}, []string{chainID}, maxEvaluations)
}
func (o Optimizer) OptimizeTable(ctx context.Context, s *model.ClusterSnapshot, input model.SimulationInput, id, version string, maxEvaluations int) (Result, error) {
	if s == nil || id == "" || version == "" {
		return Result{}, fmt.Errorf("snapshot, table ID and version are required")
	}
	for _, table := range s.ChainTables {
		if table.ID == id && table.Version == version {
			return o.optimize(ctx, s, input, Result{TableID: id, TableVersion: version}, slices.Clone(table.ChainIDs), maxEvaluations)
		}
	}
	return Result{}, fmt.Errorf("unknown table %q version %q", id, version)
}

func (o Optimizer) optimize(ctx context.Context, s *model.ClusterSnapshot, input model.SimulationInput, result Result, ids []string, budget int) (Result, error) {
	if budget < 1 || budget > MaxEvaluationLimit {
		return Result{}, fmt.Errorf("maxEvaluations must be within [1,%d]", MaxEvaluationLimit)
	}
	if len(ids) == 0 {
		return Result{}, fmt.Errorf("no chains to optimize")
	}
	if len(input.Actions) != 0 {
		return Result{}, fmt.Errorf("optimization requires an unmodified baseline")
	}
	baseline, err := o.Simulator.Simulate(ctx, s, input)
	if err != nil {
		return Result{}, fmt.Errorf("evaluate baseline: %w", err)
	}
	g, err := graph.Build(s)
	if err != nil {
		return Result{}, err
	}
	sort.Strings(ids)
	chains := make([]model.Chain, len(ids))
	for i, id := range ids {
		c, ok := g.Chain(id)
		if !ok {
			return Result{}, fmt.Errorf("unknown chain %q", id)
		}
		chains[i] = c
	}
	result.Algorithm = "deterministic-local-search-v2"
	result.Limitations = []string{"read-only local search without a global optimality guarantee", "position changes are a migration cost proxy; chunk bytes and pool reservations are unverified", "recovery pair concentration uses ordered adjacent targets as a proxy"}
	result.Baseline = baseline
	var index scoreIndex
	result.BaselineScore = score(g, input.Policy, baseline.Candidate, nil, &index)
	if !result.BaselineScore.LoadKnown || len(s.Recoveries) > 0 {
		result.Limitations = append(result.Limitations, "optimization requires aligned per-chain traffic, target budgets and no active recovery")
		return result, nil
	}
	targets := slices.Clone(s.Targets)
	sort.Slice(targets, func(i, j int) bool { return targets[i].ID < targets[j].ID })
	bestScore := result.BaselineScore
	evaluate := func(position int, changes ...model.Chain) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if result.Evaluated >= budget || result.Screened >= min(MaxEvaluationLimit, budget*32) {
			result.Truncated = true
			result.Limitations = append(result.Limitations, "evaluation budget exhausted")
			return nil
		}
		result.Screened++
		for _, candidate := range changes {
			if err := g.ValidatePlacement(candidate, input.Policy); err != nil {
				return nil
			}
		}
		result.Evaluated++
		if !better(index.bound(g, result.BaselineScore, changes), bestScore) {
			result.Pruned++
			return nil
		}
		candidateInput := input
		candidateInput.Actions = []model.Action{{Type: model.EvaluateChainCandidate, CandidateChains: changes}}
		a, err := o.Simulator.Simulate(ctx, s, candidateInput)
		if err != nil {
			return fmt.Errorf("evaluate placement: %w", err)
		}
		result.Simulated++
		if !a.FeasibleByModel {
			return nil
		}
		value := score(g, input.Policy, a.Candidate, changes, nil)
		if value.LoadKnown && better(value, bestScore) {
			result.Selected = &Candidate{Position: position, Chain: changes[0], Chains: changes, Analysis: a, Score: value}
			result.Improved = true
			bestScore = value
		}
		return nil
	}
	// Stable exchange order is also the tie-breaker for equal scores.
	for i, a := range chains {
		for _, b := range chains[i+1:] {
			for x, left := range a.OrderedTargetIDs {
				for y, right := range b.OrderedTargetIDs {
					if left == right {
						result.Screened++
						if result.Screened >= min(MaxEvaluationLimit, budget*32) {
							result.Truncated = true
							result.Limitations = append(result.Limitations, "screening budget exhausted")
							return result, nil
						}
						continue
					}
					if err := evaluate(x, replace(a, x, right), replace(b, y, left)); err != nil {
						return Result{}, err
					}
					if result.Truncated {
						return result, nil
					}
				}
			}
		}
	}
	for _, c := range chains {
		for x, old := range c.OrderedTargetIDs {
			for _, target := range targets {
				if old == target.ID {
					continue
				}
				if err := evaluate(x, replace(c, x, target.ID)); err != nil {
					return Result{}, err
				}
				if result.Truncated {
					return result, nil
				}
			}
		}
	}
	return result, nil
}

func replace(c model.Chain, position int, id string) model.Chain {
	c.OrderedTargetIDs = slices.Clone(c.OrderedTargetIDs)
	old := c.OrderedTargetIDs[position]
	c.OrderedTargetIDs[position] = id
	c.PreferredTargetIDs = slices.Clone(c.PreferredTargetIDs)
	for i, target := range c.PreferredTargetIDs {
		if target == old {
			c.PreferredTargetIDs[i] = id
		}
	}
	return c
}
