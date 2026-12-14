package cli

import (
	"archive/zip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestVerifiedExport(t *testing.T) {
	dir, m := cliSnapshot(t, time.Now())
	for _, kind := range []string{"ok", "bad cluster", "bad data", "symlink", "traversal", "duplicate"} {
		t.Run(kind, func(t *testing.T) {
			parent := t.TempDir()
			path := filepath.Join(parent, "snapshot.zip")
			file, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			z := zip.NewWriter(file)
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			add := func(name string, mode os.FileMode, body []byte) {
				h := &zip.FileHeader{Name: name}
				h.SetMode(mode)
				w, err := z.CreateHeader(h)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.Write(body); err != nil {
					t.Fatal(err)
				}
			}
			for _, entry := range entries {
				body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
				if err != nil {
					t.Fatal(err)
				}
				mode := os.FileMode(0600)
				if entry.Name() == artifact.ClusterFile {
					switch kind {
					case "bad data":
						body = []byte("{}")
					case "symlink":
						mode |= os.ModeSymlink
					case "traversal":
						add("../escape", mode, body)
					case "duplicate":
						add(entry.Name(), mode, body)
					}
				}
				add(entry.Name(), mode, body)
			}
			if err := errors.Join(z.Close(), file.Close()); err != nil {
				t.Fatal(err)
			}
			cluster := m.ClusterID
			if kind == "bad cluster" {
				cluster = "other"
			}
			out := filepath.Join(parent, "export")
			err = publishExport(path, out, cluster)
			if kind == "ok" {
				if err != nil {
					t.Fatal(err)
				}
				_, got, err := artifact.ReadSnapshot(out, artifact.DefaultLimits())
				if err != nil || got.ContentHash != m.ContentHash {
					t.Fatal("unexpected export", err)
				}
			} else if err == nil {
				t.Fatal("invalid export accepted")
			} else if _, err := os.Lstat(out); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("partial export visible", err)
			}
		})
	}
}

func TestPinnedApproval(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"conflict", "expired", "already approved", "infeasible", "binding changed", "missing hash", "wrong hash", "missing policy", "spec changed", "future", "submitted"} {
		t.Run(kind, func(t *testing.T) {
			hash := "sha256:" + strings.Repeat("d", 64)
			plan := &v1alpha1.StorageMaintenancePlan{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pending", UID: "uid1", ResourceVersion: "3", Generation: 1}, Status: v1alpha1.StorageMaintenancePlanStatus{Phase: "Simulated", FeasibleByModel: true, ValidUntilUnix: time.Now().Add(time.Minute).Unix(), AnalysisArtifactHash: hash, Binding: v1alpha1.SimulationBinding{PlanUID: "uid1", Generation: 1}}}
			plan.Spec.Snapshot = v1alpha1.SnapshotReference{ObservedAt: metav1.NewTime(time.Now().UTC().Truncate(time.Second)), Hash: hash, ConfigVersion: "1"}
			plan.Status.Binding.InputHash, plan.Status.Binding.PolicyHash = hash, hash
			if kind == "future" {
				plan.Spec.Snapshot.ObservedAt = metav1.NewTime(time.Now().UTC().Add(time.Hour).Truncate(time.Second))
			}
			specHash, err := model.CanonicalHash(plan.Spec)
			if err != nil {
				t.Fatal(err)
			}
			plan.Status.Binding.SpecHash = specHash
			switch kind {
			case "missing policy":
				plan.Status.Binding.PolicyHash = ""
			case "spec changed":
				plan.Spec.PolicyRef = "new"
			case "expired":
				plan.Status.ValidUntilUnix = time.Now().Add(-time.Hour).Unix()
			case "already approved":
				plan.Spec.Approval.Approved = true
			case "infeasible":
				plan.Status.FeasibleByModel = false
			case "binding changed":
				plan.Status.Binding.PlanUID = "old"
			}
			updates := 0
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(plan).WithInterceptorFuncs(interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				updates++
				if kind == "conflict" {
					return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("storagemaintenanceplans").GroupResource(), obj.GetName(), errors.New("changed"))
				}
				return c.Update(ctx, obj, opts...)
			}}).Build()
			key := client.ObjectKeyFromObject(plan)
			expected := hash
			if kind == "missing hash" {
				expected = ""
			}
			if kind == "wrong hash" {
				expected = "sha256:" + strings.Repeat("c", 64)
			}
			err = submitApproval(t.Context(), c, key, expected)
			if kind == "submitted" {
				if err != nil {
					t.Fatal(err)
				}
				var current v1alpha1.StorageMaintenancePlan
				if err := c.Get(t.Context(), key, &current); err != nil || !current.Spec.Approval.Approved || current.Spec.Approval.Proof != "" || current.Spec.Approval.ReviewedAnalysisHash != hash {
					t.Fatal("approval request mismatch", err)
				}
			} else if err == nil {
				t.Fatal("unsafe approval")
			}
			if kind == "conflict" && (updates != 1 || !apierrors.IsConflict(err)) {
				t.Fatal("approval conflict not preserved", updates, err)
			}
			if kind != "submitted" && kind != "conflict" && updates != 0 {
				t.Fatal("submitted invalid approval")
			}
		})
	}
}

func TestPlanReviewCommands(t *testing.T) {
	for _, verb := range []string{"inspect", "export", "diff", "explain"} {
		c, _, err := NewRootCommand().Find([]string{"plan", verb})
		if err != nil || c.Name() != verb {
			t.Errorf("missing plan %s command", verb)
		}
	}
}
