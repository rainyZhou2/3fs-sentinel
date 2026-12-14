package main

import (
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"testing"
)

func TestPinnedReferences(t *testing.T) {
	s, err := controllerScheme()
	if err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(&v1.StorageCluster{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "ns"}, Status: v1.StorageClusterStatus{LatestSnapshotHash: "new"}}, &v1.StorageMaintenancePlan{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"}, Spec: v1.MaintenancePlanSpec{Snapshot: v1.SnapshotReference{Hash: "old"}}, Status: v1.StorageMaintenancePlanStatus{AnalysisArtifactHash: "analysis"}}).Build()
	pins, err := pinned(t.Context(), c, "ns")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"old", "new", "analysis"} {
		if _, ok := pins[key]; !ok {
			t.Fatalf("lost pin %s", key)
		}
	}
}
