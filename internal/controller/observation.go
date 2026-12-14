package controller

import (
	"context"
	"fmt"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Empty policyRef preserves legacy per-plan selection. Once pinned, the
// observation and the plan must use the same validated policy revision.
func ObservationPolicy(ctx context.Context, reader client.Reader, cl *v1alpha1.StorageCluster) (model.Policy, string, error) {
	ref := cl.Spec.Observation.PolicyRef
	if ref == "" {
		return model.DefaultPolicy(cl.Spec.ClusterID), "", nil
	}
	var cr v1alpha1.StorageReliabilityPolicy
	if len(validation.IsDNS1123Subdomain(ref)) != 0 {
		return model.Policy{}, "", fmt.Errorf("invalid policy reference")
	}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: cl.Namespace, Name: ref}, &cr); err != nil {
		return model.Policy{}, "", fmt.Errorf("get observation policy: %w", err)
	}
	p, err := policy.FromCRD(&cr)
	if err != nil || p.ClusterRef != cl.Name || !observedReady(&cr, cr.Status.Conditions) {
		return model.Policy{}, "", fmt.Errorf("observation policy not ready for cluster")
	}
	hash, err := model.CanonicalHash(p)
	if err != nil || hash != cr.Status.EffectivePolicyHash {
		return model.Policy{}, "", fmt.Errorf("observation policy hash not current")
	}
	return p, hash, nil
}
