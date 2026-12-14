package model

import "time"

type ActionType string

const (
	FailSSD                  ActionType = "FailSSD"
	FailNode                 ActionType = "FailNode"
	FailRack                 ActionType = "FailRack"
	FailNetworkDomain        ActionType = "FailNetworkDomain"
	SetTargetState           ActionType = "SetTargetState"
	AddRecoveryLoad          ActionType = "AddRecoveryLoad"
	EvaluateMaintenanceBatch ActionType = "EvaluateMaintenanceBatch"
	EvaluateMaintenance      ActionType = "EvaluateMaintenance"
	EvaluateChainCandidate   ActionType = "EvaluateChainCandidate"
)

type Action struct {
	Type            ActionType     `json:"type"`
	NodeIDs         []string       `json:"nodeIDs,omitempty"`
	SecondaryNodeID string         `json:"secondaryNodeID,omitempty"`
	ResourceID      string         `json:"resourceId,omitempty"`
	TargetID        string         `json:"targetId,omitempty"`
	State           ServingState   `json:"state,omitempty"`
	RecoveryTasks   []RecoveryTask `json:"recoveryTasks,omitempty"`
	CandidateChains []Chain        `json:"candidateChains,omitempty"`
	CandidateTables []ChainTable   `json:"candidateTables,omitempty"`
}

type SimulationInput struct {
	SnapshotHash       string   `json:"snapshotHash"`
	ChainConfigVersion string   `json:"chainConfigVersion"`
	PolicyHash         string   `json:"policyHash"`
	SimulatorVersion   string   `json:"simulatorVersion"`
	Seed               int64    `json:"seed"`
	Policy             Policy   `json:"policy"`
	Actions            []Action `json:"actions"`
}

type WorkloadFinding struct {
	WorkloadID string      `json:"workloadId"`
	Level      CausalLevel `json:"level"`
	FindingIDs []string    `json:"findingIds"`
	Summary    string      `json:"summary"`
}

type FeasibilityCheck struct {
	Dimension string   `json:"dimension"`
	Status    string   `json:"status"`
	Reasons   []string `json:"reasons,omitempty"`
}
type AnalysisResult struct {
	Loads        []TargetLoad       `json:"loads,omitempty"`
	Findings     []Finding          `json:"findings"`
	Blast        *BlastRadius       `json:"blast,omitempty"`
	Redirection  *RedirectionResult `json:"redirection,omitempty"`
	Recovery     []RecoveryResult   `json:"recovery,omitempty"`
	Workload     []WorkloadFinding  `json:"workload,omitempty"`
	AtRiskChains int                `json:"atRiskChains"`
}

type MaintenanceStage struct {
	Name    string   `json:"name"`
	Status  string   `json:"status"`
	Reasons []string `json:"reasons,omitempty"`
}

type ProjectionPeak struct {
	Model       string   `json:"model"`
	Read        *float64 `json:"peakReadBps,omitempty"`
	Write       *float64 `json:"peakWriteBps,omitempty"`
	Utilization *float64 `json:"peakUtilization,omitempty"`
}
type ImpactChange struct {
	AdditionalTargets int              `json:"additionalTargets"`
	AdditionalChains  int              `json:"additionalChains"`
	Peaks             []ProjectionPeak `json:"peaks,omitempty"`
}
type SecondaryProjection struct {
	ImpactChange
	Node     string             `json:"node"`
	Hash     string             `json:"hash"`
	Feasible bool               `json:"feasibleByModel"`
	Stages   []MaintenanceStage `json:"stages"`
	Checks   []FeasibilityCheck `json:"checks"`
}
type MaintenanceAssessment struct {
	PrimaryHash  string               `json:"primaryHash,omitempty"`
	Secondary    *SecondaryProjection `json:"secondaryProjection,omitempty"`
	Nodes        []string             `json:"nodes"`
	RoleRisks    int                  `json:"roleRisks"`
	SharedChains int                  `json:"sharedChains"`
	Stages       []MaintenanceStage   `json:"stages"`
}

type AnalysisBundle struct {
	Maintenance        *MaintenanceAssessment `json:"maintenance,omitempty"`
	ClusterID          string                 `json:"clusterId"`
	ObservedAt         time.Time              `json:"observedAt"`
	SnapshotCreatedAt  time.Time              `json:"snapshotCreatedAt"`
	Checks             []FeasibilityCheck     `json:"checks,omitempty"`
	APIVersion         string                 `json:"apiVersion"`
	SnapshotHash       string                 `json:"snapshotHash"`
	ChainConfigVersion string                 `json:"chainConfigVersion"`
	PolicyHash         string                 `json:"policyHash"`
	SimulatorVersion   string                 `json:"simulatorVersion"`
	Seed               int64                  `json:"seed"`
	Input              SimulationInput        `json:"input"`
	Baseline           AnalysisResult         `json:"baseline"`
	Candidate          AnalysisResult         `json:"candidate"`
	EvidenceLevel      []EvidenceLevel        `json:"evidenceLevel"`
	ChunkLevelVerified bool                   `json:"chunkLevelVerified"`
	FeasibleByModel    bool                   `json:"feasibleByModel"`
	Limitations        []string               `json:"limitations"`
}

type Approval struct {
	Required     bool      `json:"required"`
	Approved     bool      `json:"approved"`
	Approver     string    `json:"approver,omitempty"`
	ApprovedAt   time.Time `json:"approvedAt,omitempty"`
	SnapshotHash string    `json:"snapshotHash,omitempty"`
	AnalysisHash string    `json:"analysisHash,omitempty"`
}

type MaintenancePlan struct {
	APIVersion           string         `json:"apiVersion"`
	Name                 string         `json:"name"`
	ClusterRef           string         `json:"clusterRef"`
	PolicyRef            string         `json:"policyRef"`
	Action               Action         `json:"action"`
	SnapshotHash         string         `json:"snapshotHash"`
	ObservedAt           time.Time      `json:"observedAt"`
	ConfigVersion        string         `json:"configVersion"`
	Phase                string         `json:"phase"`
	FeasibleByModel      bool           `json:"feasibleByModel"`
	ApprovedByHuman      bool           `json:"approvedByHuman"`
	AcceptedByMgmtd      bool           `json:"acceptedByMgmtd"`
	ObservedInCluster    bool           `json:"observedInCluster"`
	PerformanceValidated bool           `json:"performanceValidated"`
	Approval             Approval       `json:"approval"`
	Analysis             AnalysisBundle `json:"analysis"`
	Conditions           []string       `json:"conditions,omitempty"`
}
