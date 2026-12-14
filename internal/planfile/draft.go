package planfile

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Recheck an individual batch against its source observation before emitting
// a new object. No UID, status, annotations or approval are inherited.
func Draft(ctx context.Context, s *model.ClusterSnapshot, hash string, p model.Policy, schedule maintenance.Schedule, index int, name, ns string) (map[string]any, error) {
	in, err := maintenance.Baseline(s, hash, p, time.Now())
	if index < 1 || index > len(schedule.Batches) || len(validation.IsDNS1123Label(ns)) != 0 || name != "" && len(validation.IsDNS1123Subdomain(name)) != 0 {
		return nil, fmt.Errorf("invalid batch number, plan name or namespace")
	}
	if err != nil || schedule.SnapshotHash != in.SnapshotHash || schedule.PolicyHash != in.PolicyHash || schedule.SimulatorVersion != in.SimulatorVersion ||
		len(validation.IsDNS1123Subdomain(p.Name)) > 0 || len(validation.IsDNS1123Subdomain(p.ClusterRef)) > 0 {
		return nil, fmt.Errorf("stale or mismatched baseline or policy")
	}
	b := schedule.Batches[index-1]
	if b.MaintenanceAssessment == nil || len(b.Nodes) == 0 || len(b.Nodes) != len(b.Actions) {
		return nil, fmt.Errorf("missing assessment or inconsistent actions")
	}
	for i, a := range b.Actions {
		if a.Validate() != nil || a.Type != model.EvaluateMaintenance || a.ResourceID != b.Nodes[i] {
			return nil, fmt.Errorf("inconsistent batch actions")
		}
	}
	action := model.Action{Type: model.EvaluateMaintenanceBatch, NodeIDs: b.Nodes}
	if b.Secondary != nil {
		action.SecondaryNodeID = b.Secondary.Node
	}
	in.Actions = []model.Action{action}

	a, err := (simulator.Simulator{}).Simulate(ctx, s, in)
	if err != nil || !a.FeasibleByModel || a.Maintenance == nil || a.Maintenance.PrimaryHash != b.SimulationHash || !slices.Equal(a.Maintenance.Nodes, b.Nodes) || !time.Now().Before(planner.ValidUntil(s, p)) {
		return nil, fmt.Errorf("batch is stale, blocked or differs from the scheduled simulation")
	}
	if b.Secondary != nil && (!b.Secondary.Feasible || a.Maintenance.Secondary == nil || b.Secondary.Hash != a.Maintenance.Secondary.Hash) {
		return nil, fmt.Errorf("secondary forecast differs from schedule")
	}
	plan := v1alpha1.StorageMaintenancePlan{
		TypeMeta:   metav1.TypeMeta{Kind: "StorageMaintenancePlan", APIVersion: v1alpha1.GroupVersion.String()},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: v1alpha1.MaintenancePlanSpec{ClusterRef: p.ClusterRef, PolicyRef: p.Name,
			Action:   v1alpha1.PlanAction{Type: string(action.Type), NodeIDs: b.Nodes, SecondaryNodeID: action.SecondaryNodeID},
			Snapshot: v1alpha1.SnapshotReference{Hash: hash, ObservedAt: metav1.NewTime(s.ObservedAt.Truncate(time.Second)), ConfigVersion: s.ConfigVersion},
			Approval: v1alpha1.ApprovalSpec{Required: true}},
	}
	if name == "" {
		plan.GenerateName = "maintenance-"
	}
	return map[string]any{"apiVersion": plan.APIVersion, "kind": plan.Kind, "metadata": plan.ObjectMeta, "spec": plan.Spec}, nil
}
