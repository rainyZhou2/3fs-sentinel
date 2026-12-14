package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type GatewayEndpoint struct {
	Name                       string                 `json:"name"`
	Endpoint                   string                 `json:"endpoint"`
	CASecretRef                corev1.SecretReference `json:"caSecretRef"`
	ClientCertificateSecretRef corev1.SecretReference `json:"clientCertificateSecretRef"`
	ServerName                 string                 `json:"serverName"`
}
type ClickHouseSpec struct {
	DSNSecretRef corev1.SecretReference      `json:"dsnSecretRef"`
	ConfigMapRef corev1.LocalObjectReference `json:"configMapRef"`
}
type ObservationSpec struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	PolicyRef      string          `json:"policyRef,omitempty"`
	Interval       metav1.Duration `json:"interval"`
	MaxSnapshotAge metav1.Duration `json:"maxSnapshotAge"`
}
type StorageClusterSpec struct {
	FoundationDBSecretRef *corev1.LocalObjectReference `json:"foundationDBSecretRef,omitempty"`
	TelemetrySecretRef    *corev1.LocalObjectReference `json:"telemetrySecretRef,omitempty"`

	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:MinLength=1
	ClusterID string `json:"clusterID"`
	// +kubebuilder:validation:MaxItems=8
	// +kubebuilder:validation:MinItems=1
	Gateways               []GatewayEndpoint            `json:"gateways"`
	ClickHouse             *ClickHouseSpec              `json:"clickHouse,omitempty"`
	TopologyConfigMapRef   *corev1.LocalObjectReference `json:"topologyConfigMapRef,omitempty"`
	AIWorkloadConfigMapRef *corev1.LocalObjectReference `json:"aiWorkloadConfigMapRef,omitempty"`
	Observation            ObservationSpec              `json:"observation"`
}
type StorageClusterStatus struct {
	// +kubebuilder:validation:Pattern=`^sha256:[a-f0-9]{64}$`
	ObservationPolicyHash string             `json:"observationPolicyHash,omitempty"`
	ChainVersionsHash     string             `json:"chainVersionsHash,omitempty"`
	NextAttemptTime       *metav1.Time       `json:"nextAttemptTime,omitempty"`
	ConsecutiveFailures   int32              `json:"consecutiveFailures,omitempty"`
	Capabilities          []string           `json:"capabilities,omitempty"`
	ObservedConfigVersion string             `json:"observedConfigVersion,omitempty"`
	LatestSnapshotHash    string             `json:"latestSnapshotHash,omitempty"`
	LastSnapshotTime      *metav1.Time       `json:"lastSnapshotTime,omitempty"`
	SnapshotComplete      bool               `json:"snapshotComplete,omitempty"`
	Conditions            []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.clusterID`
// +kubebuilder:printcolumn:name="Complete",type=boolean,JSONPath=`.status.snapshotComplete`
type StorageCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              StorageClusterSpec   `json:"spec"`
	Status            StorageClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type StorageClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []StorageCluster `json:"items"`
}

func init() { SchemeBuilder.Register(&StorageCluster{}, &StorageClusterList{}) }
