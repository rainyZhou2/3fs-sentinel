package policy

import (
	"fmt"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"k8s.io/apimachinery/pkg/util/validation"
)

func FromCRD(value *v1alpha1.StorageReliabilityPolicy) (model.Policy, error) {
	if value == nil {
		return model.Policy{}, fmt.Errorf("policy is nil")
	}
	s := value.Spec
	if len(validation.IsDNS1123Subdomain(s.ClusterRef)) != 0 || len(validation.IsDNS1123Subdomain(value.Name)) != 0 {
		return model.Policy{}, fmt.Errorf("invalid policy name or cluster reference")
	}
	if len(s.Traffic.RedistributionModels) == 0 {
		return model.Policy{}, fmt.Errorf("at least one redistribution model is required")
	}
	policy := model.Policy{
		Name: value.Name, ClusterRef: s.ClusterRef, Mode: s.Mode,
		RequiredSpread:  s.FailureDomains.RequiredChainSpread,
		PreferredSpread: s.FailureDomains.PreferredChainSpread,
		Guardrails: model.Guardrails{
			MinServingTargetsPerChain:     s.Guardrails.MinServingTargetsPerChain,
			MaxAffectedChainRatio:         s.Guardrails.MaxAffectedChainRatio,
			MaxProjectedTargetUtilization: s.Guardrails.MaxProjectedTargetUtilization,
			MaxConcurrentRecoveries:       s.Guardrails.MaxConcurrentRecoveries,
			SnapshotMaxAge:                s.Guardrails.SnapshotMaxAge.Duration,
			RequireApproval:               s.Guardrails.RequireApproval,
			AllowedActions:                append([]string(nil), s.Guardrails.AllowedActions...),
		},
		BaselineWindow:                    s.Traffic.BaselineWindow.Duration,
		RedistributionModels:              append([]string(nil), s.Traffic.RedistributionModels...),
		ReserveProductionBandwidthPercent: s.Recovery.ReserveProductionBandwidthPercent,
	}
	return policy, policy.Validate()
}
