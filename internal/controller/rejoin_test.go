package controller

import (
	"testing"
	"time"

	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestApprovedBatchRejoin(t *testing.T) {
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
	if err := f.c.Status().Update(ctx, &c); err != nil {
		t.Fatal(err)
	}
	p.Spec.Action = v1.PlanAction{Type: "EvaluateMaintenanceBatch", NodeIDs: []string{"2"}}
	if err := f.c.Update(ctx, &p); err != nil {
		t.Fatal(err)
	}
	plan := f.signed(f.simulate())
	if err := f.c.Update(ctx, plan); err != nil {
		t.Fatal(err)
	}
	approved := f.step("Approved")
	hash := approved.Status.AnalysisArtifactHash
	uid := string(approved.UID)
	review := func(id, h string, ok bool) {
		t.Helper()
		got, err := f.reconciler().ReviewRejoin(ctx, f.request.NamespacedName, id, h)
		if !ok && (err == nil || got.Rejoined) || ok && (err != nil || !got.Rejoined || got.PlanUID != uid || len(got.Nodes) != 1 || got.Nodes[0] != "2" || got.AnalysisHash != hash || got.After != c.Status.LatestSnapshotHash) {
			t.Fatalf("rejoin %+v %v", got, err)
		}
	}
	review(uid, hash, false)
	s, _, err := f.store.GetSnapshot(c.Status.LatestSnapshotHash, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	f.now = f.now.Add(2 * time.Second)
	s.CreatedAt = f.now
	s.ObservedAt = f.now
	s.Quality.ObservedAt = f.now
	publish := func() {
		m, err := f.store.PutSnapshot(s)
		if err != nil {
			t.Fatal(err)
		}
		c.Status.LatestSnapshotHash = m.ContentHash
		if err := f.c.Status().Update(ctx, &c); err != nil {
			t.Fatal(err)
		}
	}
	publish()
	f.step("Superseded")
	review(uid, hash, false)
	for i := range s.Targets {
		s.Targets[i].Quality.ObservedAt = f.now
	}
	for i := range s.Nodes {
		s.Nodes[i].Quality.ObservedAt = f.now
	}
	for i := range s.Paths {
		s.Paths[i].ObservedAt = f.now
		s.Paths[i].Quality.ObservedAt = f.now
	}
	for i := range s.Metrics {
		s.Metrics[i].Quality.ObservedAt = f.now
		s.Metrics[i].WindowStart = f.now.Add(-time.Minute)
		s.Metrics[i].WindowEnd = f.now
	}
	s.Chains[0].Quality.ObservedAt = f.now
	s.ChainTables[0].Quality.ObservedAt = f.now
	s.Targets[1].Quality.StaleAfter = f.now.Add(time.Second)
	publish()
	f.now = f.now.Add(time.Second)
	review(uid, hash, false)
	s.Targets[1].Quality.StaleAfter = f.now.Add(time.Minute)
	m, err := f.store.PutSnapshot(s)
	if err != nil {
		t.Fatal(err)
	}
	c.Status.LatestSnapshotHash = m.ContentHash
	if err := f.c.Status().Update(ctx, &c); err != nil {
		t.Fatal(err)
	}
	review(uid, hash, true)
	review("other", hash, false)
	review(uid, m.ContentHash, false)
	f.key[0] ^= 1
	review(uid, hash, false)
	f.key[0] ^= 1
	f.now = f.now.Add(time.Minute)
	review(uid, hash, false)
}
