package simulator

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

// Evaluate maintenance on the original observation as well as the outage.
// Restoration is a future observation, never a simulated assertion of health.
func maintenance(ctx context.Context, b *model.AnalysisBundle, g *graph.Graph) error {
	m := &model.MaintenanceAssessment{}
	selected := map[string]bool{}
	for _, a := range b.Input.Actions {
		if a.Type != model.EvaluateMaintenance {
			continue
		}
		if selected[a.ResourceID] {
			return fmt.Errorf("duplicate maintenance node")
		}
		selected[a.ResourceID] = true
		m.Nodes = append(m.Nodes, a.ResourceID)
	}
	if len(m.Nodes) == 0 {
		return nil
	}
	sort.Strings(m.Nodes)
	b.Maintenance = m
	baseline := model.AnalysisBundle{Input: b.Input, Candidate: b.Baseline}
	assess(&baseline, g, g)
	reasons := failedReasons(baseline.Checks)
	positions, usable, err := g.PositionCoverage(ctx, b.Input.Policy)
	if err != nil {
		return err
	}
	if positions == 0 || positions != usable {
		reasons = append(reasons, "IncompletePositionCoverage")
	}
	if len(g.Snapshot().Recoveries) != 0 {
		reasons = append(reasons, "PendingRecovery")
	}
	for _, id := range m.Nodes {
		ids, err := g.TargetsForResource("Node", id)
		if err != nil {
			return err
		}
		mapped := false
		for _, tid := range ids {
			t, _ := g.Target(tid)
			if t.State != model.Serving {
				reasons = append(reasons, "MaintenanceTargetNotServing")
			}
			if len(g.ChainsForTarget(tid)) > 0 {
				mapped = true
			}
		}
		if !mapped {
			reasons = append(reasons, "MaintenanceNodeHasNoChains")
		}
	}
	var drain []string
	for _, c := range g.Snapshot().Chains {
		if err := ctx.Err(); err != nil {
			return err
		}
		hits := 0
		role := false
		active := false
		for i, tid := range c.OrderedTargetIDs {
			t, _ := g.Target(tid)
			if selected[t.NodeID] {
				hits++
				role = role || i == 0 || i == len(c.OrderedTargetIDs)-1
			}
			active = active || t.State != model.Serving
		}
		if hits == 0 {
			continue
		}
		if hits > 1 {
			m.SharedChains++
		}
		if role {
			m.RoleRisks++
		}
		if active {
			drain = append(drain, "AffectedChainNotFullyServing")
		}
	}
	if m.SharedChains > 0 {
		drain = append(drain, "SharedMaintenanceChain")
	}
	if m.RoleRisks > 0 {
		drain = append(drain, "HeadOrTailRoleRisk")
	}
	if b.Candidate.Blast == nil {
		drain = append(drain, "MissingMaintenanceOutage")
	}
	for _, a := range b.Input.Actions {
		if a.Type == model.SetTargetState || a.Type == model.EvaluateChainCandidate {
			drain = append(drain, "MaintenanceRequiresObservedPlacement")
		}
	}
	outage := failedReasons(b.Checks)
	stage := func(name string, why []string, gate bool) {
		sort.Strings(why)
		why = slices.Compact(why)
		status := "Pass"
		if len(why) > 0 {
			status = "Blocked"
			b.FeasibleByModel = false
			b.Limitations = append(b.Limitations, why...)
		}
		m.Stages = append(m.Stages, model.MaintenanceStage{Name: name, Status: status, Reasons: why})
		if gate {
			b.Checks = append(b.Checks, model.FeasibilityCheck{Dimension: name, Status: status, Reasons: why})
		}
	}
	stage("Preflight", reasons, true)
	stage("DrainReadiness", drain, true)
	stage("OfflineProjection", outage, false)
	m.Stages = append(m.Stages, model.MaintenanceStage{Name: "Rejoin", Status: "RequiresObservation", Reasons: []string{"FreshSnapshot", "ServingTargets", "NoPendingRecovery", "RecheckPolicy"}})
	b.Limitations = append(b.Limitations, "maintenance requires a new observation after rejoin and before the next batch")
	return nil
}

func failedReasons(checks []model.FeasibilityCheck) []string {
	var reasons []string
	for _, c := range checks {
		if c.Status != "Pass" && c.Status != "NotApplicable" {
			reasons = append(reasons, c.Reasons...)
		}
	}
	return reasons
}
