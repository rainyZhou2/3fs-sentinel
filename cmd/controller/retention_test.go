package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestPinnedReferences(t *testing.T) {
	s, err := controllerScheme()
	if err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(&v1.StorageCluster{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "ns"}, Status: v1.StorageClusterStatus{LatestSnapshotHash: "new"}}, &v1.StorageMaintenancePlan{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"}, Spec: v1.MaintenancePlanSpec{Approval: v1.ApprovalSpec{ReviewedAnalysisHash: "reviewed"}, Snapshot: v1.SnapshotReference{Hash: "old"}}, Status: v1.StorageMaintenancePlanStatus{AnalysisArtifactHash: "analysis", Approval: v1.ApprovalStatus{SnapshotHash: "approved-snapshot", AnalysisHash: "approved-analysis"}}}).Build()
	pins, err := pinned(t.Context(), c, "ns")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"old", "new", "analysis", "reviewed", "approved-snapshot", "approved-analysis"} {
		if _, ok := pins[key]; !ok {
			t.Fatalf("lost pin %s", key)
		}
	}
}

type changingReferences struct {
	client.Reader
	calls int
	hash  string
}

func (c *changingReferences) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("reference read lacks deadline")
	}
	if err := c.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	if clusters, ok := list.(*v1.StorageClusterList); ok {
		c.calls++
		if c.calls > 1 {
			clusters.Items = []v1.StorageCluster{{Status: v1.StorageClusterStatus{LatestSnapshotHash: c.hash}}}
		}
	}
	return nil
}

func retentionSample(t *testing.T, r *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := r.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "srf_artifact_"+name && len(family.Metric) == 1 {
			m := family.Metric[0]
			if m.Counter != nil {
				return m.Counter.GetValue()
			}
			return m.Gauge.GetValue()
		}
	}
	t.Fatalf("missing or high-cardinality metric %q", name)
	return 0
}

func TestSweepReferenceChangeAndRecovery(t *testing.T) {
	now := time.Now().UTC()
	old := now.Add(-2 * time.Hour)
	store := artifact.Store{Root: t.TempDir()}
	m, err := store.PutSnapshot(&model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "c", ConfigVersion: "1", ObservedAt: old, CreatedAt: old})
	if err != nil {
		t.Fatal(err)
	}
	path, err := store.Path(m.ContentHash)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	scheme, err := controllerScheme()
	if err != nil {
		t.Fatal(err)
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).Build()
	changing := &changingReferences{Reader: reader, hash: m.ContentHash}
	r := prometheus.NewRegistry()
	w := retentionWorker{reader: changing, store: store, namespace: "ns", ttl: time.Hour, metrics: newRetentionMetrics(r, true)}
	w.volume(t.Context())
	if retentionSample(t, r, "volume_success") != 1 || retentionSample(t, r, "volume_bytes") <= 0 {
		t.Fatal("no volume sample")
	}
	if _, n, err := w.sweep(t.Context(), now, true); n != 0 || err == nil || changing.calls != 2 {
		t.Fatalf("deleted while reference changed n=%d err=%v calls=%d", n, err, changing.calls)
	}
	if retentionSample(t, r, "retention_success") != 0 || retentionSample(t, r, "retention_failures_total") != 1 {
		t.Fatal("missing failure signal")
	}
	if _, _, err := store.GetSnapshot(m.ContentHash, artifact.DefaultLimits()); err != nil {
		t.Fatal(err)
	}
	if inv, n, err := w.sweep(t.Context(), now, true); n != 0 || err != nil || inv.ProtectedObjects != 1 || inv.ProtectedBytes == 0 || retentionSample(t, r, "protected_bytes") != float64(inv.ProtectedBytes) {
		t.Fatal(inv, n, err)
	}
	w.reader = reader
	w.pinFile = filepath.Join(t.TempDir(), "pins.json")
	if _, n, err := w.sweep(t.Context(), now, true); n != 0 || !errors.Is(err, os.ErrNotExist) {
		t.Fatal("missing pin projection failed open", n, err)
	}
	if err := os.WriteFile(w.pinFile, []byte(fmt.Sprintf(`{"version":"v1","hashes":[%q]}`, m.ContentHash)), 0600); err != nil {
		t.Fatal(err)
	}
	if inv, n, err := w.sweep(t.Context(), now, true); n != 0 || err != nil || inv.ProtectedObjects != 1 {
		t.Fatal(inv, n, err)
	}
	if err := os.WriteFile(w.pinFile, []byte(`{"version":"v1","hashes":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	w.ttl = 0
	if _, n, err := w.sweep(t.Context(), now, true); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	w.ttl = time.Hour
	if inv, n, err := w.sweep(t.Context(), now, false); n != 0 || err != nil || inv.ExpiredObjects != 1 || retentionSample(t, r, "oldest_unprotected_age_seconds") < 3600 {
		t.Fatal(inv, n, err)
	}
	ctx, cancel := context.WithDeadline(t.Context(), old)
	defer cancel()
	if _, n, err := w.sweep(ctx, now, true); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(n, err)
	}
	if inv, n, err := w.sweep(t.Context(), now, true); n != 1 || err != nil || inv.ExpiredObjects != 0 || retentionSample(t, r, "removed_total") != 1 || retentionSample(t, r, "retention_success") != 1 {
		t.Fatal(inv, n, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("expired unreferenced snapshot retained", err)
	}
	w.store.Root = filepath.Join(t.TempDir(), "missing")
	w.volume(t.Context())
	if retentionSample(t, r, "volume_success") != 0 || retentionSample(t, r, "volume_timestamp_seconds") <= 0 {
		t.Fatal("lost last valid sample or masked failure")
	}
}
