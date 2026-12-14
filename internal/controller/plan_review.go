package controller

import (
	"context"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (r *MaintenancePlanReconciler) ReviewAnalysis(ctx context.Context, key client.ObjectKey, uid, hash string) (artifact.Manifest, error) {
	var p v1alpha1.StorageMaintenancePlan
	if err := r.reader().Get(ctx, key, &p); err != nil {
		return artifact.Manifest{}, err
	}
	if uid != string(p.UID) || hash != p.Status.AnalysisArtifactHash {
		return artifact.Manifest{}, errPlanInputs
	}
	return r.review(ctx, &p)
}

// Review also serves infeasible plans, so a reviewer can see failed checks.
func (r *MaintenancePlanReconciler) review(ctx context.Context, p *v1alpha1.StorageMaintenancePlan) (artifact.Manifest, error) {
	status := p.Status
	if ctx.Err() != nil || p.DeletionTimestamp != nil || p.ResourceVersion == "" || status.ValidUntilUnix <= r.now().Unix() || status.Phase != "Simulated" || p.Spec.Approval.Approved || hasApprovalFields(p.Spec.Approval) {
		return artifact.Manifest{}, errPlanInputs
	}
	if r.Workers != nil {
		select {
		case r.Workers <- struct{}{}:
			defer func() { <-r.Workers }()
		default:
			return artifact.Manifest{}, errPlanInputs
		}
	}
	i, err := r.resolve(ctx, p)
	if err != nil || i.binding != status.Binding {
		return artifact.Manifest{}, errPlanInputs
	}
	snapshot, err := r.baseline(p, i)
	if err != nil || ctx.Err() != nil || i.deadline(snapshot) != status.ValidUntilUnix {
		return artifact.Manifest{}, errPlanInputs
	}
	a, m, err := r.Store.GetAnalysisWithManifest(status.AnalysisArtifactHash, artifact.DefaultLimits())
	if err != nil {
		return artifact.Manifest{}, err
	}
	inputHash, err := model.CanonicalHash(a.Input)
	if err != nil || inputHash != i.binding.InputHash || a.FeasibleByModel != status.FeasibleByModel || a.ClusterID != snapshot.ClusterID || !a.ObservedAt.Equal(snapshot.ObservedAt) || !a.SnapshotCreatedAt.Equal(snapshot.CreatedAt) {
		return artifact.Manifest{}, errPlanInputs
	}
	latest, err := r.resolve(ctx, p)
	if err != nil || latest.binding != i.binding {
		return artifact.Manifest{}, errPlanInputs
	}
	var current v1alpha1.StorageMaintenancePlan
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(p), &current); err != nil {
		return artifact.Manifest{}, err
	}
	if current.UID != p.UID || current.ResourceVersion != p.ResourceVersion || current.DeletionTimestamp != nil || ctx.Err() != nil || r.now().Unix() >= status.ValidUntilUnix {
		return artifact.Manifest{}, errPlanInputs
	}
	return m, nil
}
