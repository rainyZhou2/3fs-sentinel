package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type PlanAction struct {
	// +kubebuilder:validation:Enum=FailNode;FailSSD;FailRack;FailNetworkDomain;SetTargetState;SimulateNodeMaintenance;EvaluateMaintenance;AddRecoveryLoad;EvaluateChainCandidate;EvaluateMaintenanceBatch
	Type string `json:"type"`
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:items:MaxLength=128
	NodeIDs []string `json:"nodeIDs,omitempty"`
	// +kubebuilder:validation:MaxLength=128
	SecondaryNodeID    string                       `json:"secondaryNodeID,omitempty"`
	NodeID             string                       `json:"nodeID,omitempty"`
	SSDID              string                       `json:"ssdID,omitempty"`
	RackID             string                       `json:"rackID,omitempty"`
	NetworkDomainID    string                       `json:"networkDomainID,omitempty"`
	TargetID           string                       `json:"targetID,omitempty"`
	State              string                       `json:"state,omitempty"`
	ActionConfigMapRef *corev1.LocalObjectReference `json:"actionConfigMapRef,omitempty"`
}
type SnapshotReference struct {
	// +kubebuilder:validation:Pattern="^sha256:[0-9a-f]{64}$"
	Hash       string      `json:"hash"`
	ObservedAt metav1.Time `json:"observedAt"`
	// +kubebuilder:validation:MaxLength=20
	// +kubebuilder:validation:Pattern="^(0|[1-9][0-9]*)$"
	ConfigVersion string `json:"configVersion"`
}
type ApprovalSpec struct {
	Required bool `json:"required"`
	Approved bool `json:"approved,omitempty"`
	// +kubebuilder:validation:Pattern="^sha256:[0-9a-f]{64}$"
	ReviewedAnalysisHash string `json:"reviewedAnalysisHash,omitempty"`
	Approver             string `json:"approver,omitempty"`
	// +kubebuilder:validation:Pattern="^[0-9a-f]{64}$"
	Proof      string       `json:"proof,omitempty"`
	ApprovedAt *metav1.Time `json:"approvedAt,omitempty"`
}
type AffectedSummary struct {
	Targets     int `json:"targets"`
	Chains      int `json:"chains"`
	ChainTables int `json:"chainTables"`
}
type FindingSummary struct {
	ID       string `json:"id"`
	Reason   string `json:"reason"`
	Severity string `json:"severity"`
	Summary  string `json:"summary"`
}
type ApprovalStatus struct {
	ApprovedByHuman bool         `json:"approvedByHuman,omitempty"`
	Approver        string       `json:"approver,omitempty"`
	ApprovedAt      *metav1.Time `json:"approvedAt,omitempty"`
	SnapshotHash    string       `json:"snapshotHash,omitempty"`
	AnalysisHash    string       `json:"analysisHash,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="self.clusterRef == oldSelf.clusterRef && self.policyRef == oldSelf.policyRef && self.action == oldSelf.action && self.snapshot == oldSelf.snapshot && self.approval.required == oldSelf.approval.required",message="plan inputs are immutable"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.approval.approved) || !oldSelf.approval.approved || self.approval == oldSelf.approval",message="approval is immutable"
// +kubebuilder:validation:XValidation:rule="(has(self.approval.approved) && self.approval.approved) ? (has(self.approval.approver) && has(self.approval.approvedAt) && has(self.approval.proof)) : (!has(self.approval.approver) && !has(self.approval.approvedAt) && !has(self.approval.proof))",message="approval requires admission proof"
// +kubebuilder:validation:XValidation:rule="(has(self.approval.approved) && self.approval.approved) ? (has(self.approval.reviewedAnalysisHash) || (has(oldSelf.approval.approved) && oldSelf.approval.approved)) : !has(self.approval.reviewedAnalysisHash)",message="new approval requires a reviewed analysis hash"
type MaintenancePlanSpec struct {
	ClusterRef string            `json:"clusterRef"`
	PolicyRef  string            `json:"policyRef"`
	Action     PlanAction        `json:"action"`
	Snapshot   SnapshotReference `json:"snapshot"`
	Approval   ApprovalSpec      `json:"approval"`
}
type SimulationBinding struct {
	PlanUID                  string `json:"planUID,omitempty"`
	Generation               int64  `json:"generation,omitempty"`
	SpecHash                 string `json:"specHash,omitempty"`
	ClusterUID               string `json:"clusterUID,omitempty"`
	ClusterGeneration        int64  `json:"clusterGeneration,omitempty"`
	ChainVersionsHash        string `json:"chainVersionsHash,omitempty"`
	PolicyUID                string `json:"policyUID,omitempty"`
	PolicyGeneration         int64  `json:"policyGeneration,omitempty"`
	PolicyHash               string `json:"policyHash,omitempty"`
	ConfigMapUID             string `json:"configMapUID,omitempty"`
	ConfigMapResourceVersion string `json:"configMapResourceVersion,omitempty"`
	InputHash                string `json:"inputHash,omitempty"`
}
type StorageMaintenancePlanStatus struct {
	Binding        SimulationBinding `json:"binding,omitempty"`
	ValidUntilUnix int64             `json:"validUntilUnix,omitempty"`
	// +kubebuilder:validation:Enum=Pending;Simulating;Simulated;Approved;Failed;Superseded
	Phase                string          `json:"phase,omitempty"`
	FeasibleByModel      bool            `json:"feasibleByModel,omitempty"`
	AcceptedByMgmtd      bool            `json:"acceptedByMgmtd"`
	ObservedInCluster    bool            `json:"observedInCluster"`
	PerformanceValidated bool            `json:"performanceValidated"`
	Affected             AffectedSummary `json:"affected,omitempty"`
	// +kubebuilder:validation:MaxItems=100
	Risks                []FindingSummary   `json:"risks,omitempty"`
	AnalysisArtifactHash string             `json:"analysisArtifactHash,omitempty"`
	Approval             ApprovalStatus     `json:"approval,omitempty"`
	Conditions           []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.phase) || oldSelf.status.phase != 'Approved' || self.spec == oldSelf.spec",message="approved plan spec is immutable"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Feasible",type=boolean,JSONPath=`.status.feasibleByModel`
type StorageMaintenancePlan struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              MaintenancePlanSpec          `json:"spec"`
	Status            StorageMaintenancePlanStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type StorageMaintenancePlanList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []StorageMaintenancePlan `json:"items"`
}

func init() { SchemeBuilder.Register(&StorageMaintenancePlan{}, &StorageMaintenancePlanList{}) }
