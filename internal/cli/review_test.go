package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/httpserver"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func reviewFixture(t *testing.T) (string, *v1alpha1.StorageMaintenancePlan, http.Handler) {
	t.Helper()
	dir, _ := cliSnapshot(t, time.Now())
	data := runCLI(t, 10, "plan", "simulate", "--input", dir, "-f", writePlan(t, failPlan))
	var a model.AnalysisBundle
	if err := json.Unmarshal(data, &a); err != nil {
		t.Fatal(err)
	}
	store := artifact.Store{Root: t.TempDir()}
	m, err := store.PutAnalysis(&a)
	if err != nil {
		t.Fatal(err)
	}
	inputHash, err := model.CanonicalHash(a.Input)
	if err != nil {
		t.Fatal(err)
	}
	p := &v1alpha1.StorageMaintenancePlan{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "p", UID: "uid", Generation: 1, ResourceVersion: "3"},
		Spec:       v1alpha1.MaintenancePlanSpec{ClusterRef: a.Input.Policy.ClusterRef, PolicyRef: a.Input.Policy.Name, Snapshot: v1alpha1.SnapshotReference{Hash: a.SnapshotHash, ObservedAt: metav1.NewTime(a.ObservedAt), ConfigVersion: a.ChainConfigVersion}},
		Status:     v1alpha1.StorageMaintenancePlanStatus{Phase: "Simulated", ValidUntilUnix: time.Now().Add(time.Minute).Unix(), AnalysisArtifactHash: m.ContentHash, Binding: v1alpha1.SimulationBinding{PlanUID: "uid", Generation: 1, InputHash: inputHash, PolicyHash: a.PolicyHash}},
	}
	p.Status.Binding.SpecHash, err = model.CanonicalHash(p.Spec)
	if err != nil {
		t.Fatal(err)
	}
	h := httpserver.New(httpserver.Config{Store: store, Namespace: p.Namespace, TokenHash: sha256.Sum256([]byte("test")), ExportEnabled: true, PlanAnalysis: func(_ context.Context, name, uid, hash string) (artifact.Manifest, error) {
		if name != p.Name || uid != string(p.UID) || hash != m.ContentHash {
			return artifact.Manifest{}, fmt.Errorf("plan mismatch")
		}
		return m, nil
	}}).Handler()
	return dir, p, h
}

func TestReviewArchive(t *testing.T) {
	dir, p, h := reviewFixture(t)
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(p).Build()
	for _, tc := range []struct {
		ns, uid, hash string
		status        int
	}{
		{"other", "uid", p.Status.AnalysisArtifactHash, 404}, {"default", "wrong", p.Status.AnalysisArtifactHash, 409}, {"default", "uid", p.Spec.Snapshot.Hash, 409}, {"default", "uid", p.Status.AnalysisArtifactHash, 200},
	} {
		q := url.Values{"namespace": {tc.ns}, "uid": {tc.uid}, "hash": {tc.hash}}
		req := httptest.NewRequest(http.MethodGet, "/plans/p/analysis/export?"+q.Encode(), nil)
		req.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("expected %d got %d", tc.status, w.Code)
		}
		if tc.status != 200 {
			continue
		}
		if w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Content-Type") != "application/zip" {
			t.Fatal(w.Header())
		}
		archive := filepath.Join(t.TempDir(), "out.zip")
		if err := os.WriteFile(archive, w.Body.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		for _, kind := range []string{"inspect", "export", "diff", "explain", "changed", "wrong input", "wrong hash", "corrupt"} {
			t.Run(kind, func(t *testing.T) {
				old := p.DeepCopy()
				var out bytes.Buffer
				cmd := NewRootCommand()
				cmd.SetOut(&out)
				o := reviewOptions{}
				verb := kind
				switch kind {
				case "changed":
					old.ResourceVersion = "1"
				case "wrong input":
					old.Status.Binding.InputHash = p.Spec.Snapshot.Hash
				case "wrong hash":
					old.Status.AnalysisArtifactHash = p.Spec.Snapshot.Hash
				case "corrupt":
					if err := os.WriteFile(archive, []byte("bad zip"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				invalid := kind == "changed" || kind == "wrong input" || kind == "wrong hash" || kind == "corrupt"
				if invalid || kind == "export" {
					verb = "export"
					o.output = filepath.Join(t.TempDir(), "analysis")
				}
				err := o.consume(t.Context(), cmd, verb, c, old, archive)
				if invalid {
					if err == nil || out.Len() != 0 {
						t.Fatal("accepted invalid archive")
					}
					if _, err := os.Lstat(o.output); !os.IsNotExist(err) {
						t.Fatal("published partial export")
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				var report map[string]any
				if err := json.Unmarshal(out.Bytes(), &report); err != nil || report["analysisHash"] != p.Status.AnalysisArtifactHash || report["verified"] != true || report["feasibleByModel"] != false {
					t.Fatal("invalid report", err)
				}
				field := map[string]string{"inspect": "analysis", "export": "output", "diff": "atRiskChainsDelta", "explain": "checks"}[verb]
				if report[field] == nil {
					t.Fatal("missing", field)
				}
				if kind == "export" {
					runCLI(t, 0, "plan", "replay", "--input", dir, "--analysis", o.output)
				}
			})
		}
	}
}
