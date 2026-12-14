package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/controller"
	"github.com/3fsrf/3fs-reliability-fabric/internal/httpserver"
	"github.com/3fsrf/3fs-reliability-fabric/internal/observability"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/cache"
	"net/http"
	"os"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"strings"
	"time"
)

func controllerScheme() (*runtime.Scheme, error) {
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, coordinationv1.AddToScheme, v1alpha1.AddToScheme} {
		if err := add(s); err != nil {
			return nil, err
		}
	}
	return s, nil
}
func readCredential(path string, token bool) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0037 != 0 || info.Size() > 4096 {
		return nil, fmt.Errorf("credential must be a protected file of at most 4096 bytes")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if token {
		data = []byte(strings.TrimSpace(string(data)))
	}
	if len(data) < 32 || len(strings.TrimSpace(string(data))) == 0 {
		return nil, fmt.Errorf("credential requires at least 32 bytes")
	}
	return data, nil
}

type replicaHTTP struct {
	server    *http.Server
	cert, key string
	syncCache func(context.Context) bool
}

func (replicaHTTP) NeedLeaderElection() bool { return false }
func (h replicaHTTP) Start(ctx context.Context) error {
	if !h.syncCache(ctx) {
		return ctx.Err()
	}
	done := make(chan error, 1)
	go func() {
		if h.cert != "" {
			done <- httpserver.ListenAndServeTLS(h.server, h.cert, h.key)
		} else {
			done <- httpserver.ListenAndServe(h.server)
		}
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := h.server.Shutdown(shutdown); err != nil {
			return err
		}
		return <-done
	}
}

// CRD status omits false values. Only a completed analysis carries a decision.
func planStatus(plan *v1alpha1.StorageMaintenancePlan) any {
	status := plan.Status
	var decision *bool
	if status.AnalysisArtifactHash != "" || status.Phase == "Simulated" || status.Phase == "Approved" {
		decision = &status.FeasibleByModel
	}
	return struct {
		v1alpha1.StorageMaintenancePlanStatus
		BatchNodes []string `json:"batchNodes,omitempty"`
		Secondary  string   `json:"secondaryNode,omitempty"`
		Decision   *bool    `json:"feasibleByModel,omitempty"`
	}{status, plan.Spec.Action.NodeIDs, plan.Spec.Action.SecondaryNodeID, decision}
}

func registerAPI(ctx context.Context, m ctrl.Manager, store artifact.Store, reconciler *controller.MaintenancePlanReconciler, metrics *observability.Metrics, namespace, address, cert, key string, token []byte, export bool) error {
	const idIndex = "spec.clusterID"
	if err := m.GetFieldIndexer().IndexField(ctx, &v1alpha1.StorageCluster{}, idIndex, func(o client.Object) []string { return []string{o.(*v1alpha1.StorageCluster).Spec.ClusterID} }); err != nil {
		return err
	}
	// Read replicas serve policy-bound queries before they ever acquire the lease.
	policies, err := m.GetCache().GetInformer(ctx, &v1alpha1.StorageReliabilityPolicy{})
	if err != nil {
		return err
	}
	plans, err := m.GetCache().GetInformer(ctx, &v1alpha1.StorageMaintenancePlan{})
	if err != nil {
		return err
	}
	delta := func(value any, n float64) {
		if tomb, ok := value.(cache.DeletedFinalStateUnknown); ok {
			value = tomb.Obj
		}
		if p, ok := value.(*v1alpha1.StorageMaintenancePlan); ok {
			metrics.PlanDelta(p.Spec.ClusterRef, p.Status.Phase, n)
		}
	}
	if _, err := plans.AddEventHandler(cache.ResourceEventHandlerFuncs{AddFunc: func(v any) { delta(v, 1) }, DeleteFunc: func(v any) { delta(v, -1) }, UpdateFunc: func(a, b any) { delta(a, -1); delta(b, 1) }}); err != nil {
		return err
	}
	clusters, err := m.GetCache().GetInformer(ctx, &v1alpha1.StorageCluster{})
	if err != nil {
		return err
	}
	if _, err := clusters.AddEventHandler(cache.ResourceEventHandlerFuncs{DeleteFunc: func(v any) {
		if tomb, ok := v.(cache.DeletedFinalStateUnknown); ok {
			v = tomb.Obj
		}
		if c, ok := v.(*v1alpha1.StorageCluster); ok {
			metrics.Forget(c.Spec.ClusterID)
		}
	}}); err != nil {
		return err
	}
	leader := func() bool {
		select {
		case <-m.Elected():
			return true
		default:
			return false
		}
	}
	config := httpserver.Config{Store: store, Registry: metrics.Registry, TokenHash: sha256.Sum256(token), ExportEnabled: export, Leader: leader, Ready: func() bool { return clusters.HasSynced() && plans.HasSynced() && policies.HasSynced() }}
	config.LatestSnapshot = func(ctx context.Context, id string) (httpserver.CaptureStatus, error) {
		var list v1alpha1.StorageClusterList
		opts := []client.ListOption{client.InNamespace(namespace), client.Limit(2)}
		if id != "" {
			opts = append(opts, client.MatchingFields{idIndex: id})
		}
		if err := m.GetClient().List(ctx, &list, opts...); err != nil {
			return httpserver.CaptureStatus{}, fmt.Errorf("%w: %w", httpserver.ErrObservationUnavailable, err)
		}
		if len(list.Items) != 1 || list.Items[0].DeletionTimestamp != nil {
			return httpserver.CaptureStatus{}, fmt.Errorf("cluster missing or ambiguous")
		}
		cluster := &list.Items[0]
		status := cluster.Status
		policy, hash, err := controller.ObservationPolicy(ctx, m.GetClient(), cluster)
		if err != nil {
			return httpserver.CaptureStatus{}, fmt.Errorf("%w: %w", httpserver.ErrObservationUnavailable, err)
		}
		ready := meta.FindStatusCondition(status.Conditions, "Ready")
		current := hash == status.ObservationPolicyHash && ready != nil && ready.Status == metav1.ConditionTrue && ready.ObservedGeneration == cluster.Generation
		return httpserver.CaptureStatus{Policy: &policy, ObservationPolicyHash: hash, Hash: status.LatestSnapshotHash, Complete: current && status.SnapshotComplete, SupportedRPCs: status.Capabilities, ConfigVersion: status.ObservedConfigVersion}, nil
	}
	config.Namespace = namespace
	config.PlanAnalysis = func(ctx context.Context, name, uid, hash string) (artifact.Manifest, error) {
		return reconciler.ReviewAnalysis(ctx, client.ObjectKey{Namespace: namespace, Name: name}, uid, hash)
	}
	config.Rejoin = func(ctx context.Context, name, uid, hash string) (any, error) {
		return reconciler.ReviewRejoin(ctx, client.ObjectKey{Namespace: namespace, Name: name}, uid, hash)
	}
	config.PlanSummary = func(ctx context.Context, name string) (any, error) {
		var p v1alpha1.StorageMaintenancePlan
		if err := m.GetClient().Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &p); err != nil {
			return nil, err
		}
		return planStatus(&p), nil
	}
	server := &http.Server{Addr: address, Handler: httpserver.New(config).Handler(), TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13}}
	return m.Add(replicaHTTP{server, cert, key, m.GetCache().WaitForCacheSync})
}
