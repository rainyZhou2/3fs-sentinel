package controller

import (
	"context"
	"errors"
	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"testing"
	"time"
)

type captureFactory struct {
	calls    int
	now      time.Time
	offline  bool
	excess   bool
	hotJobs  bool
	deadline time.Time
}

func (f *captureFactory) Providers(ctx context.Context, _ *v1alpha1.StorageCluster) ([]provider.Provider, func(), error) {
	f.calls++
	f.deadline, _ = ctx.Deadline()
	if f.offline {
		return nil, nil, errors.New("secret failure")
	}
	return []provider.Provider{f}, func() {}, nil
}
func (f *captureFactory) Name() string { return "admin" }
func (f *captureFactory) Capabilities(context.Context) (model.CapabilitySet, error) {
	return model.CapabilitySet{ConfigVersion: "1", ChainVersionCapture: true}, nil
}
func (f *captureFactory) Collect(ctx context.Context, in model.CollectInput) (model.Fragment, error) {
	caps, _ := f.Capabilities(ctx)
	q := model.DataQuality{ObservedAt: f.now, Complete: true, MappingVersion: model.StateMappingV1}
	frag := model.Fragment{Source: "admin", ObservedAt: f.now, Complete: true, Capabilities: caps, Nodes: []model.ServiceNode{{ID: "n", Quality: q}}, Targets: []model.Target{{ID: "t", NodeID: "n", State: model.Serving, Quality: q}}, Chains: []model.Chain{{ID: "c", Version: "1", OrderedTargetIDs: []string{"t"}, Quality: q}}, ChainTables: []model.ChainTable{{ID: "a", Version: "1", ChainIDs: []string{"c"}, Quality: q}}}
	if f.hotJobs {
		chains, jobs := workloadOverload(&frag.ChainTables[0], frag.Chains[0])
		frag.Chains = append(frag.Chains, chains...)
		frag.Workloads = jobs
	}
	if f.excess {
		frag.Targets = append(frag.Targets, model.Target{ID: "u", NodeID: "n", State: model.Syncing, Quality: q})
		for _, id := range []string{"a", "b", "c", "d", "e"} {
			frag.Recoveries = append(frag.Recoveries, model.RecoveryTask{ID: id, SourceTargetID: "t", DestinationTargetID: "u"})
		}
	}
	return frag, nil
}
func TestClusterRecovery(t *testing.T) {
	s := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	ref := core.SecretReference{Name: "cert"}
	cl := &v1alpha1.StorageCluster{ObjectMeta: metav1.ObjectMeta{Name: "cl", Namespace: "ns", Generation: 1}, Spec: v1alpha1.StorageClusterSpec{ClusterID: "lab", Gateways: []v1alpha1.GatewayEndpoint{{Name: "mgmt", Endpoint: "localhost:9443", CASecretRef: ref, ClientCertificateSecretRef: ref}}, Observation: v1alpha1.ObservationSpec{Interval: metav1.Duration{Duration: time.Minute}, MaxSnapshotAge: metav1.Duration{Duration: 30 * time.Second}}}}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(cl).WithStatusSubresource(cl).Build()
	f := &captureFactory{now: time.Now().UTC().Truncate(time.Second)}
	r := &StorageClusterReconciler{Client: c, Store: artifact.Store{Root: t.TempDir()}, ProviderFactory: f, Now: func() time.Time { return f.now }}
	key := client.ObjectKeyFromObject(cl)
	reconcile := func() {
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(t.Context(), key, cl); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	if f.deadline.IsZero() || time.Until(f.deadline) > 30*time.Second {
		t.Fatal("collection deadline exceeds maximum snapshot age")
	}
	reconcile()
	hash := cl.Status.LatestSnapshotHash
	if hash == "" || cl.Status.ChainVersionsHash == "" || f.calls != 1 {
		t.Fatal(cl.Status, f.calls)
	}
	f.now = f.now.Add(time.Minute)
	f.offline = true
	reconcile()
	reconcile()
	if f.calls != 2 || cl.Status.LatestSnapshotHash != hash || cl.Status.SnapshotComplete || !meta.IsStatusConditionFalse(cl.Status.Conditions, "Ready") {
		t.Fatal(cl.Status, f.calls)
	}
	f.now = f.now.Add(time.Hour)
	f.offline = false
	reconcile()
	if hash == cl.Status.LatestSnapshotHash || !cl.Status.SnapshotComplete || cl.Status.ConsecutiveFailures != 0 {
		t.Fatal(cl.Status)
	}
	before := cl.Status.LatestSnapshotHash
	f.now = f.now.Add(time.Hour)
	f.excess = true
	reconcile()
	if cl.Status.LatestSnapshotHash == before || cl.Status.SnapshotComplete {
		t.Fatal("recovery overload should publish a degraded snapshot", cl.Status)
	}
	before = cl.Status.LatestSnapshotHash
	f.now = f.now.Add(time.Hour)
	f.excess = false
	f.hotJobs = true
	reconcile()
	ready := meta.FindStatusCondition(cl.Status.Conditions, "Ready")
	if cl.Status.LatestSnapshotHash != before || cl.Status.SnapshotComplete || ready == nil || ready.Reason != "WorkloadBudgetExceeded" || ready.Status != metav1.ConditionFalse {
		t.Fatal("overload must not replace the prior observation with a complete snapshot", cl.Status)
	}
}
