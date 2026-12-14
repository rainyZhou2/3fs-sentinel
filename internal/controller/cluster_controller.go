package controller

import (
	"context"
	"errors"
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"math/rand/v2"
	"net"
	"strconv"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/workload"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/observability"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type StorageClusterReconciler struct {
	client.Client
	Store           artifact.Store
	ProviderFactory interface {
		Providers(context.Context, *v1alpha1.StorageCluster) ([]provider.Provider, func(), error)
	}
	Metrics *observability.Metrics
	Now     func() time.Time
}

func (r *StorageClusterReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	var cluster v1alpha1.StorageCluster
	if err := r.Get(ctx, request.NamespacedName, &cluster); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	clock := time.Now
	if r.Now != nil {
		clock = r.Now
	}
	now := clock().UTC()
	old := cluster.DeepCopy()
	status := &cluster.Status
	ready := meta.FindStatusCondition(status.Conditions, "Ready")
	if ready != nil && ready.ObservedGeneration == cluster.Generation && status.NextAttemptTime != nil && now.Before(status.NextAttemptTime.Time) {
		return ctrl.Result{RequeueAfter: status.NextAttemptTime.Sub(now)}, nil
	}
	interval := cluster.Spec.Observation.Interval.Duration
	finish := func(success bool, reason, message string, delay time.Duration) (ctrl.Result, error) {
		state := metav1.ConditionTrue
		if !success {
			state = metav1.ConditionFalse
			status.SnapshotComplete = false
		}
		status.NextAttemptTime = nil
		if delay > 0 {
			next := metav1.NewTime(clock().UTC().Add(delay).Truncate(time.Second))
			status.NextAttemptTime = &next
		}
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{Type: "Ready", Status: state, Reason: reason, Message: message, ObservedGeneration: cluster.Generation, LastTransitionTime: metav1.NewTime(clock().UTC())})
		if err := r.Status().Patch(ctx, &cluster, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{})); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: delay}, nil
	}
	if err := validateCluster(&cluster); err != nil {
		if ready != nil && ready.Reason == "InvalidSpec" && ready.ObservedGeneration == cluster.Generation {
			return ctrl.Result{}, nil
		}
		return finish(false, "InvalidSpec", err.Error(), 0)
	}
	failed := func(reason string) (ctrl.Result, error) {
		status.ConsecutiveFailures = min(10, max(0, status.ConsecutiveFailures)+1)
		delay := min(15*time.Minute, interval<<uint(status.ConsecutiveFailures-1))
		delay = delay/2 + rand.N(delay/2)
		if r.Metrics != nil {
			r.Metrics.ObserveFailure(cluster.Spec.ClusterID, reason)
		}
		ctrl.LoggerFrom(ctx).Error(fmt.Errorf("%s", reason), "capture failed", "cluster", cluster.Name, "attempt", status.ConsecutiveFailures, "retryAfter", delay)
		return finish(false, reason, "capture unavailable, previous observations cannot authorize a plan", delay)
	}
	if r.Metrics != nil {
		start := time.Now()
		defer func() { r.Metrics.Capture.WithLabelValues(cluster.Spec.ClusterID).Observe(time.Since(start).Seconds()) }()
	}
	collectCtx, cancel := context.WithTimeout(ctx, min(interval, cluster.Spec.Observation.MaxSnapshotAge.Duration, 5*time.Minute))
	defer cancel()
	policy, policyHash, err := ObservationPolicy(collectCtx, r.Client, &cluster)
	if err != nil {
		return failed("ObservationPolicyUnavailable")
	}
	providers, cleanup, err := r.ProviderFactory.Providers(collectCtx, &cluster)
	if err != nil {
		return failed("ProviderConfigurationFailed")
	}
	defer cleanup()
	builder := snapshot.Builder{Providers: providers, MaxConcurrent: 3, Timeout: interval, MaxSnapshotAge: cluster.Spec.Observation.MaxSnapshotAge.Duration, Now: clock}
	value, err := builder.Build(collectCtx, cluster.Spec.ClusterID)
	if err != nil {
		return failed("SnapshotFailed")
	}
	versions, err := planner.ChainVersionsHash(value)
	if err != nil {
		return failed("InvalidChainVersions")
	}
	index, err := graph.Build(value)
	if err != nil {
		return failed("InvalidSnapshot")
	}

	analysis, err := (analyzer.Runner{}).Run(collectCtx, index, policy, nil)
	var budget *recovery.BudgetError
	if errors.As(err, &budget) {
		value.Quality.Complete = false
		value.Quality.Confidence = "Degraded"
		value.MissingData = append(value.MissingData, model.MissingData{Source: "analysis", Resource: value.ClusterID, Field: "recoveryProjection", Reason: budget.Reason})
		analysis, err = (analyzer.Runner{}).ObserveTopology(collectCtx, index, policy)
	}
	if errors.Is(err, workload.ErrBudgetExceeded) {
		return failed(workload.ErrBudgetExceeded.Error())
	}
	if err != nil {
		return failed("AnalysisFailed")
	}
	manifest, err := r.Store.PutSnapshot(value)
	if err != nil {
		return failed("PublicationFailed")
	}
	published := metav1.NewTime(clock().UTC())
	status.LastSnapshotTime = &published
	status.ObservationPolicyHash = policyHash
	status.LatestSnapshotHash = manifest.ContentHash
	status.ChainVersionsHash = versions
	status.ObservedConfigVersion = value.ConfigVersion
	status.Capabilities = value.Capabilities.SupportedRPCs
	status.SnapshotComplete = value.Quality.Complete && !value.Stale(published.Time)
	status.ConsecutiveFailures = 0
	reason, message := "SnapshotPublished", "reliability snapshot published"
	if !status.SnapshotComplete {
		reason, message = "SnapshotDegraded", "snapshot is available for observation only"
	}
	result, err := finish(status.SnapshotComplete, reason, message, interval)
	if err == nil && r.Metrics != nil {
		r.Metrics.ObserveSnapshot(value, &analysis)
	}
	return result, err
}
func (r *StorageClusterReconciler) SetupWithManager(manager ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(manager).For(&v1alpha1.StorageCluster{}).Complete(r)
}
func validateCluster(cluster *v1alpha1.StorageCluster) error {
	if cluster.Spec.ClusterID == "" || len(cluster.Spec.Gateways) == 0 || len(cluster.Spec.Gateways) > 8 {
		return fmt.Errorf("clusterID and at least one gateway are required")
	}
	if cluster.Spec.Observation.Interval.Duration < 10*time.Second || cluster.Spec.Observation.Interval.Duration > time.Hour || cluster.Spec.Observation.MaxSnapshotAge.Duration <= 0 || cluster.Spec.Observation.MaxSnapshotAge.Duration > 24*time.Hour {
		return fmt.Errorf("observation interval must be at least 10s and maxSnapshotAge positive")
	}
	for _, gateway := range cluster.Spec.Gateways {
		host, port, err := net.SplitHostPort(gateway.Endpoint)
		n, parseErr := strconv.ParseUint(port, 10, 16)
		if err != nil || host == "" || parseErr != nil || n == 0 {
			return fmt.Errorf("gateway must be host:port")
		}
		if gateway.Name == "" || gateway.Endpoint == "" || gateway.CASecretRef.Name == "" || gateway.ClientCertificateSecretRef.Name == "" {
			return fmt.Errorf("gateway identity, endpoint and certificate references are required")
		}
	}
	return nil
}
