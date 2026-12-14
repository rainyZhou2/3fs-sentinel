package controller

import (
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestObservationPolicyCapture(t *testing.T) {
	f := newPlanFixture(t)
	var plan v1alpha1.StorageMaintenancePlan
	f.read(f.request.Name, &plan)
	var cl v1alpha1.StorageCluster
	f.read(plan.Spec.ClusterRef, &cl)
	cl.Spec.Observation.Interval = metav1.Duration{Duration: time.Minute}
	cl.Spec.Observation.PolicyRef = plan.Spec.PolicyRef
	secret := core.SecretReference{Name: "gateway"}
	cl.Spec.Gateways = []v1alpha1.GatewayEndpoint{{Name: "gateway", Endpoint: "localhost:9443", CASecretRef: secret, ClientCertificateSecretRef: secret}}
	if err := f.c.Update(t.Context(), &cl); err != nil {
		t.Fatal(err)
	}
	var cr v1alpha1.StorageReliabilityPolicy
	f.read(plan.Spec.PolicyRef, &cr)
	cr.Spec.Guardrails.MaxConcurrentRecoveries = 6
	key := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&cr)}
	if err := f.c.Update(t.Context(), &cr); err != nil {
		t.Fatal(err)
	}
	if _, err := (&PolicyReconciler{Client: f.c}).Reconcile(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	p, err := policy.FromCRD(&cr)
	if err != nil {
		t.Fatal(err)
	}
	hash, err := model.CanonicalHash(p)
	if err != nil {
		t.Fatal(err)
	}
	factory := &captureFactory{now: f.now, excess: true}
	r := &StorageClusterReconciler{Client: f.c, Store: artifact.Store{Root: t.TempDir()}, ProviderFactory: factory, Now: func() time.Time { return factory.now }}
	capture := func() {
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&cl)}); err != nil {
			t.Fatal(err)
		}
		f.read(cl.Name, &cl)
	}
	capture()
	if !cl.Status.SnapshotComplete || cl.Status.ObservationPolicyHash != hash {
		t.Fatalf("custom recovery budget not used: %+v", cl.Status)
	}
	if err := f.c.Delete(t.Context(), &cr); err != nil {
		t.Fatal(err)
	}
	factory.now = factory.now.Add(2 * time.Minute)
	capture()
	if cl.Status.SnapshotComplete || factory.calls != 1 {
		t.Fatal("silently fell back to default")
	}
}

func TestPinnedPolicyRejectsOtherPlan(t *testing.T) {
	f := newPlanFixture(t)
	f.step("Pending")
	var plan v1alpha1.StorageMaintenancePlan
	f.read(f.request.Name, &plan)
	var cl v1alpha1.StorageCluster
	f.read(plan.Spec.ClusterRef, &cl)
	cl.Spec.Observation.PolicyRef = "other"
	if err := f.c.Update(t.Context(), &cl); err != nil {
		t.Fatal(err)
	}
	f.step("Failed")
}
