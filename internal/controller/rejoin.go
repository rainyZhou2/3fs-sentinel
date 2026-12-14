package controller

import (
	"context"

	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A newer publication supersedes the old recommendation. Its signed, immutable
// scope remains useful for comparing observations, never for another approval.
func (r *MaintenancePlanReconciler) ReviewRejoin(ctx context.Context, key client.ObjectKey, uid, hash string) (maintenance.Verification, error) {
	var out maintenance.Verification
	if r.Workers != nil {
		select {
		case r.Workers <- struct{}{}:
			defer func() { <-r.Workers }()
		default:
			return out, errPlanInputs
		}
	}
	reader := r.reader()
	var plan v1.StorageMaintenancePlan
	if err := reader.Get(ctx, key, &plan); err != nil {
		return out, err
	}
	b, a := plan.Status.Binding, plan.Status.Approval
	spec, err := specHash(plan.Spec)
	if err != nil || plan.DeletionTimestamp != nil || uid == "" || string(plan.UID) != uid || b.PlanUID != uid || b.Generation+1 != plan.Generation || b.SpecHash != spec ||
		(plan.Status.Phase != "Approved" && plan.Status.Phase != "Superseded") || !plan.Status.FeasibleByModel || !a.ApprovedByHuman || a.AnalysisHash != hash || a.SnapshotHash != plan.Spec.Snapshot.Hash || a.Approver != plan.Spec.Approval.Approver ||
		!verifiedApproval(r.ApprovalKey, &plan, r.now()) || hash != plan.Status.AnalysisArtifactHash || !validReferences(plan.Spec) {
		return out, errPlanInputs
	}
	action, err := policy.PlanAction(plan.Spec.Action, nil)
	if err != nil || action.Type != model.EvaluateMaintenanceBatch {
		return out, errPlanInputs
	}
	var cluster v1.StorageCluster
	var cr v1.StorageReliabilityPolicy
	if err := reader.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: plan.Spec.ClusterRef}, &cluster); err != nil {
		return out, err
	}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: plan.Spec.PolicyRef}, &cr); err != nil {
		return out, err
	}
	p, err := policy.FromCRD(&cr)
	if err != nil {
		return out, errPlanInputs
	}
	digest, err := model.CanonicalHash(p)
	status := cluster.Status
	if err != nil || !observedReady(&cluster, status.Conditions) || !observedReady(&cr, cr.Status.Conditions) ||
		string(cluster.UID) != b.ClusterUID || cluster.Generation != b.ClusterGeneration || string(cr.UID) != b.PolicyUID || cr.Generation != b.PolicyGeneration ||
		p.ClusterRef != cluster.Name || cluster.Spec.Observation.PolicyRef != cr.Name || digest != b.PolicyHash || digest != status.ObservationPolicyHash ||
		cr.Status.EffectivePolicyHash != digest || !status.SnapshotComplete || status.ChainVersionsHash != b.ChainVersionsHash {
		return out, errPlanInputs
	}
	before, _, err := r.Store.GetSnapshot(a.SnapshotHash, artifact.DefaultLimits())
	if err != nil {
		return out, err
	}
	in, err := maintenance.Baseline(before, a.SnapshotHash, p, before.CreatedAt)
	if err != nil || before.ClusterID != cluster.Spec.ClusterID {
		return out, errPlanInputs
	}
	in.Actions = []model.Action{action}
	h, err := model.CanonicalHash(in)
	if err != nil || h != b.InputHash {
		return out, errPlanInputs
	}
	after, _, err := r.Store.GetSnapshot(status.LatestSnapshotHash, artifact.DefaultLimits())
	if err != nil {
		return out, err
	}
	if !planner.EvidenceAfter(after, plan.Spec.Approval.ApprovedAt.Time) || after.ConfigVersion != status.ObservedConfigVersion {
		return out, errPlanInputs
	}
	prior, err := graph.Build(before)
	if err != nil {
		return out, err
	}
	current, err := graph.Build(after)
	if err != nil {
		return out, err
	}
	out, err = maintenance.Verify(ctx, prior, current, in, status.LatestSnapshotHash, action.NodeIDs, r.now())
	if err != nil {
		return out, err
	}
	out.PlanUID, out.AnalysisHash = uid, hash
	if deadline := after.ObservedAt.Add(cluster.Spec.Observation.MaxSnapshotAge.Duration); deadline.Before(out.ValidUntil) {
		out.ValidUntil = deadline
	}
	// Do not return a positive result across a concurrent policy or snapshot change.
	for _, source := range []client.Object{&plan, &cr, &cluster} {
		current := source.DeepCopyObject().(client.Object)
		if err := reader.Get(ctx, client.ObjectKeyFromObject(source), current); err != nil {
			return maintenance.Verification{}, err
		}
		if source.GetUID() != current.GetUID() || source.GetResourceVersion() != current.GetResourceVersion() {
			return maintenance.Verification{}, errPlanInputs
		}
	}
	if ctx.Err() != nil || !r.now().Before(out.ValidUntil) {
		return maintenance.Verification{}, errPlanInputs
	}
	return out, nil
}
