package controller

import (
	"context"
	"reflect"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type PolicyReconciler struct{ client.Client }

func (r *PolicyReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var value v1alpha1.StorageReliabilityPolicy
	if err := r.Get(ctx, request.NamespacedName, &value); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if value.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}
	old := value.DeepCopy()
	converted, err := policy.FromCRD(&value)
	ready, stalled := metav1.ConditionTrue, metav1.ConditionFalse
	reason, message := "PolicyValidated", "effective policy validated"
	value.Status.EffectivePolicyHash = ""
	if err != nil {
		ready, stalled = metav1.ConditionFalse, metav1.ConditionTrue
		reason, message = "InvalidPolicy", "policy failed validation"
	} else {
		value.Status.EffectivePolicyHash, err = model.CanonicalHash(converted)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	condition := metav1.Condition{Type: "Ready", Status: ready, Reason: reason, Message: message, ObservedGeneration: value.Generation}
	meta.SetStatusCondition(&value.Status.Conditions, condition)
	condition.Type, condition.Status = "Stalled", stalled
	meta.SetStatusCondition(&value.Status.Conditions, condition)
	if reflect.DeepEqual(old.Status, value.Status) {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{}, r.Status().Patch(ctx, &value, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{}))
}

func (r *PolicyReconciler) SetupWithManager(manager ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(manager).For(&v1alpha1.StorageReliabilityPolicy{}).Complete(r)
}
