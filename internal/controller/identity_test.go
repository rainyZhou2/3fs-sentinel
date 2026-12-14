package controller

import (
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"testing"
)

func TestRejectGhostApprovalRejoin(t *testing.T) {
	f := newPlanFixture(t)
	ctx := t.Context()
	var p v1.StorageMaintenancePlan
	var c v1.StorageCluster
	var policy v1.StorageReliabilityPolicy
	f.read(f.request.Name, &p)
	f.read("cluster", &c)
	f.read("policy", &policy)
	policy.Spec.FailureDomains.RequiredChainSpread = "rack"
	if err := f.c.Update(ctx, &policy); err != nil {
		t.Fatal(err)
	}
	if _, err := (&PolicyReconciler{Client: f.c}).Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&policy)}); err != nil {
		t.Fatal(err)
	}
	f.read("policy", &policy)
	c.Spec.Observation.PolicyRef = policy.Name
	if err := f.c.Update(ctx, &c); err != nil {
		t.Fatal(err)
	}
	c.Status.ObservationPolicyHash = policy.Status.EffectivePolicyHash
	s, _, err := f.store.GetSnapshot(c.Status.LatestSnapshotHash, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	s.FailureDomains = []model.FailureDomain{{ID: "ghost", Type: "Node", NodeIDs: []string{"2"}}}
	m, err := f.store.PutSnapshot(s)
	if err != nil {
		t.Fatal(err)
	}
	p.Spec.Snapshot.Hash = m.ContentHash
	c.Status.LatestSnapshotHash = m.ContentHash
	if err := f.c.Status().Update(ctx, &c); err != nil {
		t.Fatal(err)
	}
	p.Spec.Action = v1.PlanAction{Type: "EvaluateMaintenanceBatch", NodeIDs: []string{"ghost"}}
	if err := f.c.Update(ctx, &p); err != nil {
		t.Fatal(err)
	}
	f.step("Pending")
	f.step("Simulating")
	rejected := f.step("Failed")
	if rejected.Status.FeasibleByModel || f.reconciler().MaintenancePlanAdmission()(ctx, approvalRequest(t, rejected)).Allowed {
		t.Fatal("ghost approval allowed")
	}
	if v, err := f.reconciler().ReviewRejoin(ctx, f.request.NamespacedName, string(p.UID), rejected.Status.AnalysisArtifactHash); err == nil || v.Rejoined {
		t.Fatal("ghost rejoined")
	}
}
