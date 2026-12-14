package planner

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func Transition(plan *model.MaintenancePlan, next string) error {
	var allowed bool
	switch plan.Phase {
	case "":
		allowed = next == "Pending"
	case "Pending":
		allowed = next == "Simulating" || next == "Failed" || next == "Superseded"
	case "Simulating":
		allowed = next == "Simulated" || next == "Failed" || next == "Superseded"
	case "Simulated":
		allowed = next == "Approved" || next == "Superseded"
	case "Failed":
		allowed = next == "Pending"
	case "Approved":
		allowed = next == "Superseded"
	}
	if !allowed {
		return fmt.Errorf("illegal plan transition %s -> %s", plan.Phase, next)
	}
	plan.Phase = next
	return nil
}

func ChainVersionsHash(snapshot *model.ClusterSnapshot) (string, error) {
	if snapshot == nil {
		return "", fmt.Errorf("missing snapshot")
	}
	versions := make(map[string]string, len(snapshot.Chains))
	for _, chain := range snapshot.Chains {
		if _, ok := versions[chain.ID]; ok || chain.ID == "" {
			return "", fmt.Errorf("invalid chain identity")
		}
		if v, err := model.CanonicalVersion(chain.Version); err != nil || v != chain.Version {
			return "", fmt.Errorf("invalid chain version")
		}
		versions[chain.ID] = chain.Version
	}
	return model.CanonicalHash(versions)
}

func ValidateBaseline(plan *model.MaintenancePlan, snapshot *model.ClusterSnapshot, policy model.Policy, snapshotHash string, now time.Time) error {
	if snapshot == nil || snapshotHash == "" || plan.SnapshotHash != snapshotHash || plan.ConfigVersion == "" || plan.ConfigVersion != snapshot.ConfigVersion || !plan.ObservedAt.Equal(snapshot.ObservedAt.Truncate(time.Second)) {
		return fmt.Errorf("snapshot identity mismatch")
	}
	if err := policy.Validate(); err != nil {
		return err
	}
	if policy.ClusterRef != plan.ClusterRef || policy.Name != plan.PolicyRef || policy.Mode != "recommend" || !slices.Contains(policy.Guardrails.AllowedActions, "Recommend") || (policy.Guardrails.RequireApproval && !plan.Approval.Required) {
		return fmt.Errorf("policy does not allow this recommendation")
	}
	if !snapshot.Quality.Complete || snapshot.ConfigChangedDuringCapture || snapshot.ObservedAt.IsZero() || snapshot.CreatedAt.After(now) || snapshot.ObservedAt.After(snapshot.CreatedAt) || !now.Before(ValidUntil(snapshot, policy)) || len(snapshot.MissingData) > 0 {
		return fmt.Errorf("snapshot is incomplete, inconsistent or stale")
	}
	if !snapshot.Capabilities.ChainVersionCapture || snapshot.Capabilities.ConfigVersion != snapshot.ConfigVersion || len(snapshot.Chains) == 0 {
		return fmt.Errorf("snapshot does not establish chain versions")
	}
	for _, chain := range snapshot.Chains {
		if !chain.Quality.Complete {
			return fmt.Errorf("incomplete chain observation")
		}
	}
	return nil
}

func ValidUntil(snapshot *model.ClusterSnapshot, policy model.Policy) time.Time {
	deadline := snapshot.ObservedAt.Add(policy.Guardrails.SnapshotMaxAge)
	if snapshot.Quality.StaleAfter.Before(deadline) {
		deadline = snapshot.Quality.StaleAfter
	}
	// Older and externally generated snapshots may not propagate per-source deadlines.
	shorten := func(t time.Time) {
		if !t.IsZero() && t.Before(deadline) {
			deadline = t
		}
	}
	for i := range snapshot.Metrics {
		shorten(snapshot.Metrics[i].Quality.StaleAfter)
	}
	for _, path := range snapshot.Paths {
		shorten(path.Quality.StaleAfter)
		if path.Path == "ReadProbe" {
			shorten(path.ObservedAt.Add(policy.Guardrails.SnapshotMaxAge))
		}
	}
	return deadline
}

func ValidateApproval(plan *model.MaintenancePlan, snapshot *model.ClusterSnapshot, policy model.Policy, snapshotHash, analysisHash, approver string, now time.Time) error {
	if plan.Phase != "Simulated" || strings.TrimSpace(approver) == "" || analysisHash == "" {
		return fmt.Errorf("approval requires a simulated plan, identity and analysis")
	}
	if err := ValidateBaseline(plan, snapshot, policy, snapshotHash, now); err != nil {
		return err
	}
	a := &plan.Analysis
	if a.ClusterID != snapshot.ClusterID || !a.ObservedAt.Equal(snapshot.ObservedAt) || !a.SnapshotCreatedAt.Equal(snapshot.CreatedAt) {
		return fmt.Errorf("analysis is bound to another observation")
	}
	if !plan.FeasibleByModel || !a.FeasibleByModel || a.APIVersion != model.AnalysisAPIVersion || a.ChunkLevelVerified || a.SnapshotHash != snapshotHash || a.ChainConfigVersion != snapshot.ConfigVersion || a.SimulatorVersion == "" {
		return fmt.Errorf("analysis is infeasible or mismatched")
	}
	policyHash, err := model.CanonicalHash(policy)
	if err != nil {
		return err
	}
	inputHash, err := model.CanonicalHash(a.Input)
	if err != nil {
		return err
	}
	expectedHash, err := model.CanonicalHash(model.SimulationInput{SnapshotHash: snapshotHash, ChainConfigVersion: snapshot.ConfigVersion, PolicyHash: policyHash, SimulatorVersion: a.SimulatorVersion, Policy: policy, Actions: []model.Action{plan.Action}})
	if err != nil {
		return err
	}
	if a.PolicyHash != policyHash || inputHash != expectedHash || a.Seed != 0 {
		return fmt.Errorf("analysis inputs changed")
	}
	if err := Transition(plan, "Approved"); err != nil {
		return err
	}
	plan.ApprovedByHuman = true
	plan.Approval = model.Approval{Required: plan.Approval.Required, Approved: true, Approver: approver, ApprovedAt: now.UTC(), SnapshotHash: snapshotHash, AnalysisHash: analysisHash}
	return nil
}
