package maintenance

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
)

type Verification struct {
	BeforeObservedAt time.Time                `json:"beforeObservedAt,omitzero"`
	AfterObservedAt  time.Time                `json:"afterObservedAt,omitzero"`
	PlanUID          string                   `json:"planUID,omitempty"`
	AnalysisHash     string                   `json:"analysisHash,omitempty"`
	ValidUntil       time.Time                `json:"validUntil,omitzero"`
	Nodes            []string                 `json:"nodes"`
	Before           string                   `json:"beforeHash"`
	After            string                   `json:"afterHash"`
	PolicyHash       string                   `json:"policyHash"`
	Rejoined         bool                     `json:"rejoined"`
	Reasons          []string                 `json:"reasons,omitempty"`
	Checks           []model.FeasibilityCheck `json:"checks"`
}

func Verify(ctx context.Context, before, after *graph.Graph, in model.SimulationInput, hash string, nodes []string, now time.Time) (Verification, error) {
	report := Verification{Nodes: slices.Sorted(slices.Values(nodes)), Before: in.SnapshotHash, After: hash, PolicyHash: in.PolicyHash}
	a, b := before.Snapshot(), after.Snapshot()
	report.BeforeObservedAt, report.AfterObservedAt = a.ObservedAt, b.ObservedAt
	if a.ClusterID != b.ClusterID || !planner.EvidenceAfter(b, a.CreatedAt) || hash == in.SnapshotHash {
		return report, fmt.Errorf("expected a newer non-overlapping observation of the same cluster")
	}
	post, err := Baseline(b, hash, in.Policy, now)
	if err != nil {
		return report, err
	}
	positions, usable, err := after.PositionCoverage(ctx, in.Policy)
	if err != nil {
		return report, err
	}
	if positions == 0 || positions != usable {
		report.Reasons = append(report.Reasons, "IncompletePositionCoverage")
	}
	if !before.SamePlacement(after) || slices.ContainsFunc(a.Chains, func(c model.Chain) bool {
		v, ok := after.Chain(c.ID)
		return !ok || c.Version != v.Version
	}) {
		report.Reasons = append(report.Reasons, "TopologyDrift")
	}
	if len(b.Recoveries) != 0 {
		report.Reasons = append(report.Reasons, "PendingRecovery")
	}
	for _, t := range b.Targets {
		if t.State != model.Serving || model.NormalizeState(t.RawPublicState) != model.Serving || !t.Quality.UsableAt(b.CreatedAt, in.Policy.Guardrails.SnapshotMaxAge) {
			report.Reasons = append(report.Reasons, "TargetNotConfirmedServing")
			break
		}
	}
	for _, node := range nodes {
		ids, err := after.TargetsForResource("Node", node)
		if err != nil || !slices.ContainsFunc(ids, func(id string) bool { return len(after.ChainsForTarget(id)) != 0 }) {
			report.Reasons = append(report.Reasons, "MissingRejoinedNode")
			break
		}
	}
	assessment, err := (simulator.Simulator{}).Simulate(ctx, b, post)
	if err != nil {
		return report, err
	}
	report.ValidUntil = planner.ValidUntil(b, in.Policy)
	report.Checks = assessment.Checks
	report.Rejoined = len(report.Reasons) == 0 && assessment.FeasibleByModel
	return report, nil
}
