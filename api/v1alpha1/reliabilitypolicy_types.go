package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

type FailureDomainPolicy struct {
	// +kubebuilder:validation:Enum=node;ssd;rack;networkDomain
	RequiredChainSpread string `json:"requiredChainSpread"`
	// +kubebuilder:validation:Enum=node;ssd;rack;networkDomain
	PreferredChainSpread string `json:"preferredChainSpread,omitempty"`
}
type GuardrailPolicy struct {
	// +kubebuilder:validation:Minimum=1
	MinServingTargetsPerChain int `json:"minServingTargetsPerChain"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	MaxAffectedChainRatio float64 `json:"maxAffectedChainRatio"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	MaxProjectedTargetUtilization float64 `json:"maxProjectedTargetUtilization"`
	// +kubebuilder:validation:Minimum=1
	MaxConcurrentRecoveries int             `json:"maxConcurrentRecoveries"`
	SnapshotMaxAge          metav1.Duration `json:"snapshotMaxAge"`
	RequireApproval         bool            `json:"requireApproval"`
	// +kubebuilder:validation:MaxItems=2
	// +kubebuilder:validation:items:Enum=Recommend;EmitEvent
	AllowedActions []string `json:"allowedActions"`
}
type TrafficPolicy struct {
	BaselineWindow metav1.Duration `json:"baselineWindow"`
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=2
	// +kubebuilder:validation:items:Enum=proportional;uniform
	RedistributionModels []string `json:"redistributionModels"`
}
type RecoveryPolicy struct {
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	ReserveProductionBandwidthPercent float64 `json:"reserveProductionBandwidthPercent"`
}
type StorageReliabilityPolicySpec struct {
	ClusterRef string `json:"clusterRef"`
	// +kubebuilder:validation:Enum=observe;recommend
	Mode           string              `json:"mode"`
	FailureDomains FailureDomainPolicy `json:"failureDomains"`
	Guardrails     GuardrailPolicy     `json:"guardrails"`
	Traffic        TrafficPolicy       `json:"traffic"`
	Recovery       RecoveryPolicy      `json:"recovery"`
}
type StorageReliabilityPolicyStatus struct {
	EffectivePolicyHash string             `json:"effectivePolicyHash,omitempty"`
	Conditions          []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="self.spec.mode != 'execute'",message="execute mode is disabled"
type StorageReliabilityPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              StorageReliabilityPolicySpec   `json:"spec"`
	Status            StorageReliabilityPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type StorageReliabilityPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []StorageReliabilityPolicy `json:"items"`
}

func init() { SchemeBuilder.Register(&StorageReliabilityPolicy{}, &StorageReliabilityPolicyList{}) }
