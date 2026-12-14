package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type planInputs struct {
	binding   v1alpha1.SimulationBinding
	clusterID string
	maxAge    time.Duration
	input     model.SimulationInput
}

var errPlanInputs = errors.New("invalid plan inputs")

func (r *MaintenancePlanReconciler) reader() client.Reader {
	if r.Reader != nil {
		return r.Reader
	}
	return r.Client
}

func observedReady(obj client.Object, conditions []metav1.Condition) bool {
	ready := meta.FindStatusCondition(conditions, "Ready")
	return obj.GetUID() != "" && obj.GetGeneration() > 0 && obj.GetDeletionTimestamp() == nil && ready != nil && ready.Status == metav1.ConditionTrue && ready.ObservedGeneration == obj.GetGeneration()
}

func (r *MaintenancePlanReconciler) resolve(ctx context.Context, p *v1alpha1.StorageMaintenancePlan) (planInputs, error) {
	var inputs planInputs
	s := p.Spec
	if !validReferences(s) || p.UID == "" || p.Generation <= 0 {
		return inputs, errPlanInputs
	}
	if _, err := r.Store.Path(s.Snapshot.Hash); err != nil {
		return inputs, errPlanInputs
	}
	binding := &inputs.binding
	binding.PlanUID, binding.Generation = string(p.UID), p.Generation
	if s.Approval.Approved {
		binding.Generation--
	}
	var err error
	binding.SpecHash, err = specHash(s)
	if err != nil {
		return inputs, err
	}
	get := func(name string, object client.Object) error {
		return r.reader().Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, object)
	}
	var config []byte
	if ref := s.Action.ActionConfigMapRef; ref != nil {
		var cm corev1.ConfigMap
		if err := get(ref.Name, &cm); err != nil {
			return inputs, err
		}
		if cm.UID == "" || cm.ResourceVersion == "" || cm.DeletionTimestamp != nil {
			return inputs, errPlanInputs
		}
		binding.ConfigMapUID, binding.ConfigMapResourceVersion = string(cm.UID), cm.ResourceVersion
		config = []byte(cm.Data["action.json"])
	}
	action, err := policy.PlanAction(s.Action, config)
	if err != nil {
		return inputs, fmt.Errorf("%w: invalid action", errPlanInputs)
	}
	var cr v1alpha1.StorageReliabilityPolicy
	if err := get(s.PolicyRef, &cr); err != nil {
		return inputs, err
	}
	converted, err := policy.FromCRD(&cr)
	if err != nil || converted.ClusterRef != s.ClusterRef || !observedReady(&cr, cr.Status.Conditions) {
		return inputs, fmt.Errorf("%w: policy unavailable", errPlanInputs)
	}
	binding.PolicyUID, binding.PolicyGeneration = string(cr.UID), cr.Generation
	binding.PolicyHash, err = model.CanonicalHash(converted)
	if err != nil {
		return inputs, err
	}
	if cr.Status.EffectivePolicyHash != binding.PolicyHash {
		return inputs, fmt.Errorf("%w: outdated policy", errPlanInputs)
	}
	inputs.input = model.SimulationInput{SnapshotHash: s.Snapshot.Hash, ChainConfigVersion: s.Snapshot.ConfigVersion, PolicyHash: binding.PolicyHash, SimulatorVersion: simulator.Version, Policy: converted, Actions: []model.Action{action}}
	binding.InputHash, err = model.CanonicalHash(inputs.input)
	if err != nil {
		return inputs, err
	}
	var cluster v1alpha1.StorageCluster
	if err := get(s.ClusterRef, &cluster); err != nil {
		return inputs, err
	}
	status := cluster.Status
	if action.Type == model.EvaluateMaintenanceBatch && cluster.Spec.Observation.PolicyRef == "" {
		return inputs, fmt.Errorf("%w: a batch requires a pinned observation policy", errPlanInputs)
	}
	if ref := cluster.Spec.Observation.PolicyRef; ref != "" && (s.PolicyRef != ref || status.ObservationPolicyHash != binding.PolicyHash) {
		return inputs, fmt.Errorf("%w: does not match observed policy", errPlanInputs)
	}
	if !observedReady(&cluster, status.Conditions) || !status.SnapshotComplete || status.ChainVersionsHash == "" || status.LatestSnapshotHash != s.Snapshot.Hash || status.ObservedConfigVersion != s.Snapshot.ConfigVersion {
		return inputs, fmt.Errorf("%w: cluster baseline not current", errPlanInputs)
	}
	inputs.clusterID, inputs.maxAge = cluster.Spec.ClusterID, cluster.Spec.Observation.MaxSnapshotAge.Duration
	binding.ClusterUID, binding.ClusterGeneration = string(cluster.UID), cluster.Generation
	binding.ChainVersionsHash = status.ChainVersionsHash
	return inputs, nil
}

func (i planInputs) domain(p *v1alpha1.StorageMaintenancePlan) model.MaintenancePlan {
	return model.MaintenancePlan{
		Phase: p.Status.Phase, ClusterRef: p.Spec.ClusterRef, PolicyRef: p.Spec.PolicyRef, Action: i.input.Actions[0],
		SnapshotHash: p.Spec.Snapshot.Hash, ObservedAt: p.Spec.Snapshot.ObservedAt.Time, ConfigVersion: p.Spec.Snapshot.ConfigVersion,
		Approval: model.Approval{Required: p.Spec.Approval.Required}, FeasibleByModel: p.Status.FeasibleByModel,
	}
}

func (i planInputs) deadline(s *model.ClusterSnapshot) int64 {
	return min(planner.ValidUntil(s, i.input.Policy).Unix(), s.ObservedAt.Add(i.maxAge).Unix())
}

func (r *MaintenancePlanReconciler) baseline(p *v1alpha1.StorageMaintenancePlan, i planInputs) (*model.ClusterSnapshot, error) {
	snapshot, m, err := r.Store.GetSnapshot(i.input.SnapshotHash, artifact.DefaultLimits())
	if err != nil {
		return nil, fmt.Errorf("read snapshot: %w", err)
	}
	if m.ContentHash != i.input.SnapshotHash || !m.Complete || snapshot.ClusterID != i.clusterID || i.deadline(snapshot) <= r.now().Unix() {
		return nil, errPlanInputs
	}
	versions, err := planner.ChainVersionsHash(snapshot)
	if err != nil || versions != i.binding.ChainVersionsHash {
		return nil, errPlanInputs
	}
	domain := i.domain(p)
	if err := planner.ValidateBaseline(&domain, snapshot, i.input.Policy, m.ContentHash, r.now()); err != nil {
		return nil, err
	}
	return snapshot, nil
}
