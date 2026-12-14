//go:build integration

package integration

import (
	"context"
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"path/filepath"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"strings"
	"testing"
	"time"
)

func TestCRDs(t *testing.T) {
	env := envtest.Environment{UseExistingCluster: new(bool), CRDDirectoryPaths: []string{filepath.Join("..", "..", "config", "crd", "bases")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := runtime.NewScheme()
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	plan := &v1.StorageMaintenancePlan{ObjectMeta: metav1.ObjectMeta{Name: "plan", Namespace: "default"}, Spec: v1.MaintenancePlanSpec{ClusterRef: "cluster", PolicyRef: "policy", Action: v1.PlanAction{Type: "FailNode", NodeID: "1"}, Snapshot: v1.SnapshotReference{Hash: "sha256:" + strings.Repeat("a", 64), ConfigVersion: "1", ObservedAt: metav1.Now()}, Approval: v1.ApprovalSpec{Required: true}}}
	if err := c.Create(ctx, plan); err != nil {
		t.Fatal(err)
	}
	plan.Status.Phase = "Simulating"
	if err := c.Status().Update(ctx, plan); err != nil {
		t.Fatal(err)
	}
	plan.Spec.Action.NodeID = "2"
	if err := c.Update(ctx, plan); !apierrors.IsInvalid(err) {
		t.Fatalf("expected mutable input rejected: %v", err)
	}
	plan.Spec.Action.NodeID = "1"
	plan.Spec.Approval.Approved = true
	if err := c.Update(ctx, plan); !apierrors.IsInvalid(err) {
		t.Fatalf("accepted unsigned approval: %v", err)
	}
}
