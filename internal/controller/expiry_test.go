package controller

import (
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"testing"
	"time"
)

func TestApprovalRejectsExpiredTarget(t *testing.T) {
	f := newPlanFixture(t)
	ctx := t.Context()
	var p v1.StorageMaintenancePlan
	var c v1.StorageCluster
	var policy v1.StorageReliabilityPolicy
	f.read(f.request.Name, &p)
	f.read("cluster", &c)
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
	s.Targets[1].Quality.StaleAfter = f.now.Add(time.Second)
	m, err := f.store.PutSnapshot(s)
	if err != nil {
		t.Fatal(err)
	}
	p.Spec.Snapshot.Hash = m.ContentHash
	c.Status.LatestSnapshotHash = m.ContentHash
	if err := f.c.Status().Update(ctx, &c); err != nil {
		t.Fatal(err)
	}
	p.Spec.Action = v1.PlanAction{Type: "EvaluateMaintenanceBatch", NodeIDs: []string{"2"}}
	if err := f.c.Update(ctx, &p); err != nil {
		t.Fatal(err)
	}
	simulated := f.simulate()
	f.now = f.now.Add(2 * time.Second)
	if f.reconciler().MaintenancePlanAdmission()(ctx, approvalRequest(t, simulated)).Allowed {
		t.Fatal("signed after target expired")
	}
	f.step("Superseded")
}
