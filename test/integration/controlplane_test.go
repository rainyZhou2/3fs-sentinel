//go:build integration

package integration

import (
	"context"
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"os"
	"path/filepath"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"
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
	reference := filepath.Join("..", "lab")
	cluster := &v1.StorageCluster{}
	for name, resource := range map[string]client.Object{"cluster.yaml": cluster, "policy.yaml": &v1.StorageReliabilityPolicy{}} {
		data, err := os.ReadFile(filepath.Join(reference, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := yaml.UnmarshalStrict(data, resource); err != nil {
			t.Fatal(err)
		}
		resource.SetNamespace("default")
		if err := c.Create(ctx, resource); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	rules, err := policy.LoadFile(filepath.Join(reference, "policy.yaml"))
	if err != nil || rules.ClusterRef != cluster.Name || cluster.Spec.Observation.PolicyRef != rules.Name || rules.Mode != "recommend" || !rules.Guardrails.RequireApproval {
		t.Fatalf("invalid reference policy: %+v %v", rules, err)
	}
	badPin := cluster.DeepCopy()
	badPin.Spec.Observation.PolicyRef = "Other/Policy"
	if err := c.Update(ctx, badPin); !apierrors.IsInvalid(err) {
		t.Fatalf("accepted invalid observation reference: %v", err)
	}
	badPin = cluster.DeepCopy()
	badPin.Status.ObservationPolicyHash = "sha256:abcd"
	if err := c.Status().Update(ctx, badPin); !apierrors.IsInvalid(err) {
		t.Fatalf("accepted invalid observation hash: %v", err)
	}
	plan := &v1.StorageMaintenancePlan{ObjectMeta: metav1.ObjectMeta{Name: "plan", Namespace: "default"}, Spec: v1.MaintenancePlanSpec{ClusterRef: "cluster", PolicyRef: "policy", Action: v1.PlanAction{Type: "FailNode", NodeID: "1"}, Snapshot: v1.SnapshotReference{Hash: "sha256:" + strings.Repeat("a", 64), ConfigVersion: "1", ObservedAt: metav1.Now()}, Approval: v1.ApprovalSpec{Required: true}}}
	batch := plan.DeepCopy()
	batch.Name = "batch"
	batch.Spec.Action = v1.PlanAction{Type: "EvaluateMaintenanceBatch", NodeIDs: []string{"1", "2"}, SecondaryNodeID: "3"}
	if err := c.Create(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(batch), batch); err != nil || len(batch.Spec.Action.NodeIDs) != 2 || batch.Spec.Action.SecondaryNodeID != "3" {
		t.Fatalf("batch identity lost: %v", err)
	}
	batch.Spec.Action.NodeIDs[1] = "4"
	if err := c.Update(ctx, batch); !apierrors.IsInvalid(err) {
		t.Fatalf("batch changed: %v", err)
	}
	batch.Spec.Action.NodeIDs[1] = "2"
	batch.Spec.Action.SecondaryNodeID = "5"
	if err := c.Update(ctx, batch); !apierrors.IsInvalid(err) {
		t.Fatalf("stress scenario changed: %v", err)
	}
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
	stamp := metav1.Now()
	plan.Spec.Approval.Approver = "reviewer"
	plan.Spec.Approval.ApprovedAt = &stamp
	plan.Spec.Approval.Proof = strings.Repeat("b", 64)
	for _, hash := range []string{"", "sha256:abcd"} {
		plan.Spec.Approval.ReviewedAnalysisHash = hash
		if err := c.Update(ctx, plan); !apierrors.IsInvalid(err) {
			t.Fatalf("CEL/schema accepted missing or invalid review hash: %v", err)
		}
	}
	plan.Spec.Approval.ReviewedAnalysisHash = "sha256:" + strings.Repeat("a", 64)
	if err := c.Update(ctx, plan); err != nil {
		t.Fatal(err)
	}
	plan.Spec.Approval.ReviewedAnalysisHash = "sha256:" + strings.Repeat("b", 64)
	if err := c.Update(ctx, plan); !apierrors.IsInvalid(err) {
		t.Fatalf("CEL accepted changed review hash: %v", err)
	}
}
