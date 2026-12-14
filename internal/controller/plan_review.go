package controller

import (
	"context"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Only the bounded decision factors cross the console boundary. Full inputs,
// workload records and analysis details remain subject to export permission.
type Assessment struct {
	UID         string                       `json:"planUID"`
	Hash        string                       `json:"analysisHash"`
	Snapshot    string                       `json:"snapshotHash"`
	Policy      string                       `json:"policyHash"`
	Feasible    bool                         `json:"feasibleByModel"`
	Checks      []model.FeasibilityCheck     `json:"checks"`
	Maintenance *model.MaintenanceAssessment `json:"maintenance,omitempty"`
}
type reviewedPlan struct {
	manifest   artifact.Manifest
	assessment Assessment
}

func (r *MaintenancePlanReconciler) ReviewAnalysis(ctx context.Context, key client.ObjectKey, uid, hash string) (artifact.Manifest, error) {
	v, err := r.reviewBound(ctx, key, uid, hash)
	return v.manifest, err
}
func (r *MaintenancePlanReconciler) ReviewAssessment(ctx context.Context, key client.ObjectKey, uid, hash string) (Assessment, error) {
	v, err := r.reviewBound(ctx, key, uid, hash)
	return v.assessment, err
}

func (r *MaintenancePlanReconciler) reviewBound(ctx context.Context, key client.ObjectKey, uid, hash string) (reviewedPlan, error) {
	var p v1alpha1.StorageMaintenancePlan
	if err := r.reader().Get(ctx, key, &p); err != nil {
		return reviewedPlan{}, err
	}
	if uid != string(p.UID) || hash != p.Status.AnalysisArtifactHash {
		return reviewedPlan{}, errPlanInputs
	}
	return r.review(ctx, &p)
}

// Review also serves infeasible plans, so a reviewer can see failed checks.
func (r *MaintenancePlanReconciler) review(ctx context.Context, p *v1alpha1.StorageMaintenancePlan) (reviewedPlan, error) {
	status := p.Status
	if ctx.Err() != nil || p.DeletionTimestamp != nil || p.ResourceVersion == "" || status.ValidUntilUnix <= r.now().Unix() || status.Phase != "Simulated" || p.Spec.Approval.Approved || hasApprovalFields(p.Spec.Approval) {
		return reviewedPlan{}, errPlanInputs
	}
	if r.Workers != nil {
		select {
		case r.Workers <- struct{}{}:
			defer func() { <-r.Workers }()
		default:
			return reviewedPlan{}, errPlanInputs
		}
	}
	i, err := r.resolve(ctx, p)
	if err != nil || i.binding != status.Binding {
		return reviewedPlan{}, errPlanInputs
	}
	snapshot, err := r.baseline(p, i)
	if err != nil || ctx.Err() != nil || i.deadline(snapshot) != status.ValidUntilUnix {
		return reviewedPlan{}, errPlanInputs
	}
	a, m, err := r.Store.GetAnalysisWithManifest(status.AnalysisArtifactHash, artifact.DefaultLimits())
	if err != nil {
		return reviewedPlan{}, err
	}
	inputHash, err := model.CanonicalHash(a.Input)
	if err != nil || inputHash != i.binding.InputHash || a.FeasibleByModel != status.FeasibleByModel || a.ClusterID != snapshot.ClusterID || !a.ObservedAt.Equal(snapshot.ObservedAt) || !a.SnapshotCreatedAt.Equal(snapshot.CreatedAt) {
		return reviewedPlan{}, errPlanInputs
	}
	latest, err := r.resolve(ctx, p)
	if err != nil || latest.binding != i.binding {
		return reviewedPlan{}, errPlanInputs
	}
	var current v1alpha1.StorageMaintenancePlan
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(p), &current); err != nil {
		return reviewedPlan{}, err
	}
	if current.UID != p.UID || current.ResourceVersion != p.ResourceVersion || current.DeletionTimestamp != nil || ctx.Err() != nil || r.now().Unix() >= status.ValidUntilUnix {
		return reviewedPlan{}, errPlanInputs
	}
	return reviewedPlan{m, Assessment{string(p.UID), m.ContentHash, a.SnapshotHash, a.PolicyHash, a.FeasibleByModel, a.Checks, a.Maintenance}}, nil
}
