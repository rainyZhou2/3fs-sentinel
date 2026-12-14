package blastradius

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Analyzer struct{}

func (Analyzer) Analyze(ctx context.Context, g *graph.Graph, policy model.Policy, kind, resourceID string) (model.BlastRadius, error) {
	failed, err := g.TargetsForResource(kind, resourceID)
	if err != nil {
		return model.BlastRadius{}, err
	}
	return Analyzer{}.AnalyzeTargets(ctx, g, policy, kind, resourceID, failed)
}

func (Analyzer) AnalyzeTargets(ctx context.Context, g *graph.Graph, policy model.Policy, kind, resourceID string, failed []string) (model.BlastRadius, error) {
	if err := ctx.Err(); err != nil {
		return model.BlastRadius{}, err
	}
	if err := policy.Validate(); err != nil {
		return model.BlastRadius{}, err
	}
	failed = append([]string(nil), failed...)
	sort.Strings(failed)
	failed = slices.Compact(failed)
	if len(failed) == 0 {
		return model.BlastRadius{}, nil
	}
	failedSet := make(map[string]struct{}, len(failed))
	chainSet := map[string]struct{}{}
	for _, targetID := range failed {
		if _, ok := g.Target(targetID); !ok {
			return model.BlastRadius{}, fmt.Errorf("unknown target %q", targetID)
		}
		failedSet[targetID] = struct{}{}
		for _, chainID := range g.ChainsForTarget(targetID) {
			chainSet[chainID] = struct{}{}
		}
	}
	result := model.BlastRadius{ResourceKind: kind, ResourceID: resourceID, FailedTargetIDs: failed}
	tableSet := map[string]struct{}{}
	secondarySet := map[string]struct{}{}
	chainIDs := sortedKeys(chainSet)
	result.AffectedChainIDs = chainIDs
	for _, chainID := range chainIDs {
		if err := ctx.Err(); err != nil {
			return model.BlastRadius{}, err
		}
		chain, _ := g.Chain(chainID)
		impact := model.ChainImpact{ChainID: chainID, Version: chain.Version}
		for _, targetID := range chain.OrderedTargetIDs {
			if _, ok := failedSet[targetID]; ok {
				impact.FailedTargetIDs = append(impact.FailedTargetIDs, targetID)
				continue
			}
			impact.RemainingTargets = append(impact.RemainingTargets, targetID)
			target, _ := g.Target(targetID)
			switch target.State {
			case model.Serving:
				impact.RemainingStates.Serving++
			case model.Syncing:
				impact.RemainingStates.Syncing++
			case model.Offline:
				impact.RemainingStates.Offline++
			default:
				impact.RemainingStates.Unknown++
			}
			for _, domain := range g.DomainsForTarget(targetID) {
				if domain != kind+"/"+resourceID {
					secondarySet[domain] = struct{}{}
				}
			}
		}
		impact.BelowPolicy = impact.RemainingStates.Serving < policy.Guardrails.MinServingTargetsPerChain
		result.ChainImpacts = append(result.ChainImpacts, impact)
		for _, tableID := range g.TablesForChain(chainID) {
			tableSet[tableID] = struct{}{}
		}
	}
	result.AffectedTableIDs = sortedKeys(tableSet)
	result.SecondaryExposure = sortedKeys(secondarySet)
	result.Limitations = append(result.Limitations, "chunkLevelVerified=false", "affected data bytes are unknown without chunk and space data")
	return result, nil
}

func sortedKeys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for key := range set {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}
