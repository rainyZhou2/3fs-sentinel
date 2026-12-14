package chainrisk

import (
	"context"
	"fmt"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Analyzer struct{}

func (Analyzer) Name() string { return "chain-risk" }

func (Analyzer) Analyze(ctx context.Context, g *graph.Graph, policy model.Policy) ([]model.Finding, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	chains := append([]model.Chain(nil), g.Snapshot().Chains...)
	sort.Slice(chains, func(i, j int) bool { return chains[i].ID < chains[j].ID })
	var findings []model.Finding
	for _, chain := range chains {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		counts := model.ChainStateCount{}

		for index, targetID := range chain.OrderedTargetIDs {
			target, _ := g.Target(targetID)
			switch target.State {
			case model.Serving:
				counts.Serving++
			case model.Syncing:
				counts.Syncing++
			case model.Offline:
				counts.Offline++
			default:
				counts.Unknown++
			}
			if target.State == model.Unknown || target.Quality.Complete == false {
				findings = append(findings, finding("StateUnknown", "warning", chain.ID, "target "+targetID+" state or quality is unknown"))
			}
			if (index == 0 || index == len(chain.OrderedTargetIDs)-1) && target.State != model.Serving {
				findings = append(findings, finding("HeadOrTailRoleRisk", "critical", chain.ID, fmt.Sprintf("ordered role target %s is %s", targetID, target.State)))
			}
		}
		if !g.Spread(chain.OrderedTargetIDs, "ssd") {
			findings = append(findings, finding("PhysicalDeviceSharedOrUnknown", "critical", chain.ID, "target SSD identities are shared, ambiguous or unavailable"))
		}
		if counts.Serving < policy.Guardrails.MinServingTargetsPerChain {
			findings = append(findings, finding("ServingReplicaReduced", "critical", chain.ID, fmt.Sprintf("serving targets %d below required %d", counts.Serving, policy.Guardrails.MinServingTargetsPerChain)))
		}
		if counts.Syncing > 0 {
			findings = append(findings, finding("RecoveryInProgress", "warning", chain.ID, fmt.Sprintf("%d targets are syncing", counts.Syncing)))
		}
		if !g.Spread(chain.OrderedTargetIDs, policy.RequiredSpread) {
			findings = append(findings, finding("FailureDomainShared", "critical", chain.ID, "targets do not satisfy required "+policy.RequiredSpread+" spread"))
		}
		if policy.PreferredSpread != "" && !g.Spread(chain.OrderedTargetIDs, policy.PreferredSpread) {
			findings = append(findings, finding("PreferredFailureDomainShared", "warning", chain.ID, "targets do not satisfy preferred "+policy.PreferredSpread+" spread"))
		}
	}
	return findings, nil
}

func finding(reason, severity, chainID, summary string) model.Finding {
	return model.Finding{
		ID:     "chainrisk:" + reason + ":" + chainID + ":" + summary,
		Reason: reason, Severity: severity, ResourceKind: "Chain", ResourceID: chainID,
		ChainID: chainID, Summary: summary, Evidence: []model.EvidenceLevel{model.TopologyDerived},
		Limitations: []string{"chunkLevelVerified=false"},
	}
}
