package model

import "time"

const (
	SnapshotAPIVersion = "snapshot.storage.3fsrf.io/v1alpha1"
	AnalysisAPIVersion = "analysis.storage.3fsrf.io/v1alpha1"
	PlanAPIVersion     = "plan.storage.3fsrf.io/v1alpha1"
	StateMappingV1     = "3fs-public-state-v1"
)

type ServingState string

const (
	Serving ServingState = "Serving"
	Syncing ServingState = "Syncing"
	Offline ServingState = "Offline"
	Unknown ServingState = "Unknown"
)

type EvidenceLevel string

const (
	TopologyDerived      EvidenceLevel = "TopologyDerived"
	MetricEstimated      EvidenceLevel = "MetricEstimated"
	ClusterConfirmed     EvidenceLevel = "ClusterConfirmed"
	PerformanceValidated EvidenceLevel = "PerformanceValidated"
)

type CausalLevel string

const (
	Observed           CausalLevel = "Observed"
	Correlated         CausalLevel = "Correlated"
	ContributingFactor CausalLevel = "ContributingFactor"
	RootCauseCandidate CausalLevel = "RootCauseCandidate"
	ValidatedCause     CausalLevel = "ValidatedCause"
)

type DataQuality struct {
	Source         string    `json:"source"`
	ObservedAt     time.Time `json:"observedAt"`
	StaleAfter     time.Time `json:"staleAfter"`
	Complete       bool      `json:"complete"`
	Confidence     string    `json:"confidence"`
	MappingVersion string    `json:"mappingVersion,omitempty"`
	RawReference   string    `json:"rawReference,omitempty"`
	Limitation     string    `json:"limitation,omitempty"`
}

type CapabilitySet struct {
	TopologyFingerprint string   `json:"topologyFingerprint,omitempty"`
	Release             string   `json:"release,omitempty"`
	ConfigVersion       string   `json:"configVersion"`
	SupportedRPCs       []string `json:"supportedRpcs"`
	ChunkLevelVerified  bool     `json:"chunkLevelVerified"`
	ChainVersionCapture bool     `json:"chainVersionCapture"`
}

type CollectInput struct {
	ClusterID string `json:"clusterId"`
}

type Fragment struct {
	Source         string           `json:"source"`
	ObservedAt     time.Time        `json:"observedAt"`
	Complete       bool             `json:"complete"`
	Capabilities   CapabilitySet    `json:"capabilities"`
	Nodes          []ServiceNode    `json:"nodes,omitempty"`
	Targets        []Target         `json:"targets,omitempty"`
	Chains         []Chain          `json:"chains,omitempty"`
	ChainTables    []ChainTable     `json:"chainTables,omitempty"`
	FailureDomains []FailureDomain  `json:"failureDomains,omitempty"`
	Metrics        []TargetMetrics  `json:"metrics,omitempty"`
	Recoveries     []RecoveryTask   `json:"recoveries,omitempty"`
	Workloads      []WorkloadRecord `json:"workloads,omitempty"`
	Paths          []PathHealth     `json:"paths,omitempty"`
	Missing        []MissingData    `json:"missingData,omitempty"`
}

type ServiceNode struct {
	ID              string      `json:"id"`
	Role            string      `json:"role"`
	Status          string      `json:"status"`
	Hostname        string      `json:"hostname,omitempty"`
	PID             int64       `json:"pid,omitempty"`
	Tags            []string    `json:"tags,omitempty"`
	TagSetHash      string      `json:"tagSetHash,omitempty"`
	LastHeartbeatAt time.Time   `json:"lastHeartbeatAt,omitempty"`
	ConfigVersion   string      `json:"configVersion"`
	ReleaseVersion  string      `json:"releaseVersion,omitempty"`
	Rack            string      `json:"rack,omitempty"`
	NetworkDomain   string      `json:"networkDomain,omitempty"`
	Targets         []string    `json:"-"`
	Quality         DataQuality `json:"quality"`
}

type Target struct {
	ID             string       `json:"id"`
	NodeID         string       `json:"nodeId"`
	PhysicalDevice string       `json:"physicalDevice,omitempty"`
	DiskIndex      *int64       `json:"diskIndex,omitempty"`
	RawLocalState  string       `json:"rawLocalState,omitempty"`
	RawPublicState string       `json:"rawPublicState,omitempty"`
	State          ServingState `json:"state"`
	UsedSizeBytes  *uint64      `json:"usedSizeBytes,omitempty"`
	Quality        DataQuality  `json:"quality"`
}

type Chain struct {
	ID                 string      `json:"id"`
	Version            string      `json:"version"`
	OrderedTargetIDs   []string    `json:"orderedTargetIds"`
	PreferredTargetIDs []string    `json:"preferredTargetIds,omitempty"`
	ChunkLevelVerified bool        `json:"chunkLevelVerified"`
	Quality            DataQuality `json:"quality"`
}

type ChainTable struct {
	ExpectedChains int         `json:"expectedChains,omitempty"`
	ID             string      `json:"id"`
	Version        string      `json:"version"`
	Desc           string      `json:"description,omitempty"`
	ChainIDs       []string    `json:"chainIds"`
	Quality        DataQuality `json:"quality"`
}

type FailureDomain struct {
	ID           string   `json:"id"`
	Type         string   `json:"type"`
	NodeIDs      []string `json:"nodeIds,omitempty"`
	DeviceIDs    []string `json:"deviceIds,omitempty"`
	NetworkPaths []string `json:"networkPaths,omitempty"`
}

const (
	MissingTagReason = "no counter samples for tag in window"
	NodeUnreachable  = "node endpoint unreachable"
	NodeTimeout      = "node request timed out"
)

type MissingData struct {
	Source     string    `json:"source"`
	Resource   string    `json:"resource"`
	Field      string    `json:"field"`
	Reason     string    `json:"reason"`
	ObservedAt time.Time `json:"observedAt,omitzero"`
}

type TargetMetrics struct {
	TargetID        string      `json:"targetId"`
	ChainID         string      `json:"chainId,omitempty"`
	WindowStart     time.Time   `json:"windowStart"`
	WindowEnd       time.Time   `json:"windowEnd"`
	Aggregation     string      `json:"aggregation"`
	ReadBPS         *float64    `json:"readBps,omitempty"`
	WriteBPS        *float64    `json:"writeBps,omitempty"`
	BackgroundRead  *float64    `json:"backgroundReadBps,omitempty"`
	BackgroundWrite *float64    `json:"backgroundWriteBps,omitempty"`
	SafeReadBPS     *float64    `json:"safeReadBps,omitempty"`
	SafeWriteBPS    *float64    `json:"safeWriteBps,omitempty"`
	QueryID         string      `json:"queryId,omitempty"`
	SchemaVersion   string      `json:"schemaVersion"`
	Quality         DataQuality `json:"quality"`
}

type RecoveryTask struct {
	Evidence             *RecoveryEvidence `json:"evidence,omitempty"`
	ID                   string            `json:"id"`
	SourceTargetID       string            `json:"sourceTargetId"`
	DestinationTargetID  string            `json:"destinationTargetId"`
	PendingSyncBytes     *uint64           `json:"pendingSyncBytes,omitempty"`
	NetworkPathID        string            `json:"networkPathId"`
	NetworkProductionBPS *float64          `json:"networkProductionBps,omitempty"`
	NetworkCapacityBPS   Estimate          `json:"networkCapacityBps"`
	PolicyLimitBPS       *float64          `json:"policyLimitBps,omitempty"`
}

type PathHealth struct {
	Path       string      `json:"path"`
	State      string      `json:"state"`
	ObservedAt time.Time   `json:"observedAt"`
	Detail     string      `json:"detail,omitempty"`
	Quality    DataQuality `json:"quality"`
}

type WorkloadRecord struct {
	ID             string         `json:"id"`
	Kind           string         `json:"kind"`
	ChainTableID   string         `json:"chainTableId"`
	MappingTrusted bool           `json:"mappingTrusted"`
	WindowStart    time.Time      `json:"windowStart"`
	WindowEnd      time.Time      `json:"windowEnd"`
	SLOBreached    SLOObservation `json:"sloBreached,omitzero"`
	ObservedP99MS  *float64       `json:"observedP99Ms,omitempty"`
	Quality        DataQuality    `json:"quality"`
}

type ClusterSnapshot struct {
	APIVersion                 string           `json:"apiVersion"`
	ClusterID                  string           `json:"clusterId"`
	CreatedAt                  time.Time        `json:"createdAt"`
	ObservedAt                 time.Time        `json:"observedAt"`
	ConfigVersion              string           `json:"configVersion"`
	ConfigChangedDuringCapture bool             `json:"configChangedDuringCapture"`
	Capabilities               CapabilitySet    `json:"capabilities"`
	Nodes                      []ServiceNode    `json:"nodes"`
	Targets                    []Target         `json:"targets"`
	Chains                     []Chain          `json:"chains"`
	ChainTables                []ChainTable     `json:"chainTables"`
	FailureDomains             []FailureDomain  `json:"failureDomains"`
	Metrics                    []TargetMetrics  `json:"metricWindows"`
	Recoveries                 []RecoveryTask   `json:"recoveryTasks,omitempty"`
	Workloads                  []WorkloadRecord `json:"workloads,omitempty"`
	Paths                      []PathHealth     `json:"paths,omitempty"`
	MissingData                []MissingData    `json:"missingData,omitempty"`
	Quality                    DataQuality      `json:"quality"`
}

func (s *ClusterSnapshot) Clone() *ClusterSnapshot {
	if s == nil {
		return nil
	}
	out := *s
	out.Nodes = append([]ServiceNode(nil), s.Nodes...)
	for i := range out.Nodes {
		out.Nodes[i].Targets = append([]string(nil), s.Nodes[i].Targets...)
		out.Nodes[i].Tags = append([]string(nil), s.Nodes[i].Tags...)
	}
	out.Targets = append([]Target(nil), s.Targets...)
	for i := range out.Targets {
		out.Targets[i] = cloneTarget(s.Targets[i])
	}
	out.Chains = append([]Chain(nil), s.Chains...)
	for i := range out.Chains {
		out.Chains[i].OrderedTargetIDs = append([]string(nil), s.Chains[i].OrderedTargetIDs...)
		out.Chains[i].PreferredTargetIDs = append([]string(nil), s.Chains[i].PreferredTargetIDs...)
	}
	out.ChainTables = append([]ChainTable(nil), s.ChainTables...)
	for i := range out.ChainTables {
		out.ChainTables[i].ChainIDs = append([]string(nil), s.ChainTables[i].ChainIDs...)
	}
	out.FailureDomains = append([]FailureDomain(nil), s.FailureDomains...)
	for i := range out.FailureDomains {
		out.FailureDomains[i].NodeIDs = append([]string(nil), s.FailureDomains[i].NodeIDs...)
		out.FailureDomains[i].DeviceIDs = append([]string(nil), s.FailureDomains[i].DeviceIDs...)
		out.FailureDomains[i].NetworkPaths = append([]string(nil), s.FailureDomains[i].NetworkPaths...)
	}
	out.Metrics = append([]TargetMetrics(nil), s.Metrics...)
	for i := range out.Metrics {
		out.Metrics[i] = cloneMetrics(s.Metrics[i])
	}
	out.Recoveries = append([]RecoveryTask(nil), s.Recoveries...)
	for i := range out.Recoveries {
		out.Recoveries[i] = cloneRecovery(s.Recoveries[i])
	}
	out.Workloads = append([]WorkloadRecord(nil), s.Workloads...)
	for i := range out.Workloads {
		out.Workloads[i].ObservedP99MS = cloneFloat(s.Workloads[i].ObservedP99MS)
	}
	out.Paths = append([]PathHealth(nil), s.Paths...)
	out.MissingData = append([]MissingData(nil), s.MissingData...)
	out.Capabilities.SupportedRPCs = append([]string(nil), s.Capabilities.SupportedRPCs...)
	return &out
}

func cloneTarget(in Target) Target {
	out := in
	if in.DiskIndex != nil {
		v := *in.DiskIndex
		out.DiskIndex = &v
	}
	if in.UsedSizeBytes != nil {
		v := *in.UsedSizeBytes
		out.UsedSizeBytes = &v
	}
	return out
}

func cloneMetrics(in TargetMetrics) TargetMetrics {
	out := in
	out.ReadBPS = cloneFloat(in.ReadBPS)
	out.WriteBPS = cloneFloat(in.WriteBPS)
	out.BackgroundRead = cloneFloat(in.BackgroundRead)
	out.BackgroundWrite = cloneFloat(in.BackgroundWrite)
	out.SafeReadBPS = cloneFloat(in.SafeReadBPS)
	out.SafeWriteBPS = cloneFloat(in.SafeWriteBPS)
	return out
}

func cloneRecovery(in RecoveryTask) RecoveryTask {
	out := in
	if in.Evidence != nil {
		e := *in.Evidence
		if e.TotalBytes != nil {
			v := *e.TotalBytes
			e.TotalBytes = &v
		}
		if e.CompletedBytes != nil {
			v := *e.CompletedBytes
			e.CompletedBytes = &v
		}
		out.Evidence = &e
	}
	if in.PendingSyncBytes != nil {
		v := *in.PendingSyncBytes
		out.PendingSyncBytes = &v
	}
	out.NetworkProductionBPS = cloneFloat(in.NetworkProductionBPS)
	out.PolicyLimitBPS = cloneFloat(in.PolicyLimitBPS)
	return out
}

func cloneFloat(in *float64) *float64 {
	if in == nil {
		return nil
	}
	v := *in
	return &v
}

type Estimate struct {
	Known      bool    `json:"known"`
	Lower      float64 `json:"lower,omitempty"`
	Upper      float64 `json:"upper,omitempty"`
	Unit       string  `json:"unit"`
	Method     string  `json:"method"`
	Confidence string  `json:"confidence"`
}

type Finding struct {
	ID           string          `json:"id"`
	Reason       string          `json:"reason"`
	Severity     string          `json:"severity"`
	ResourceKind string          `json:"resourceKind"`
	ResourceID   string          `json:"resourceId"`
	ChainID      string          `json:"chainId,omitempty"`
	Summary      string          `json:"summary"`
	Evidence     []EvidenceLevel `json:"evidence"`
	Limitations  []string        `json:"limitations,omitempty"`
}

type Guardrails struct {
	MinServingTargetsPerChain     int           `json:"minServingTargetsPerChain"`
	MaxAffectedChainRatio         float64       `json:"maxAffectedChainRatio"`
	MaxProjectedTargetUtilization float64       `json:"maxProjectedTargetUtilization"`
	MaxConcurrentRecoveries       int           `json:"maxConcurrentRecoveries"`
	SnapshotMaxAge                time.Duration `json:"snapshotMaxAgeNanos"`
	RequireApproval               bool          `json:"requireApproval"`
	AllowedActions                []string      `json:"allowedActions"`
}

type Policy struct {
	Name                              string        `json:"name"`
	ClusterRef                        string        `json:"clusterRef"`
	Mode                              string        `json:"mode"`
	RequiredSpread                    string        `json:"requiredChainSpread"`
	PreferredSpread                   string        `json:"preferredChainSpread"`
	Guardrails                        Guardrails    `json:"guardrails"`
	BaselineWindow                    time.Duration `json:"baselineWindowNanos"`
	RedistributionModels              []string      `json:"redistributionModels"`
	ReserveProductionBandwidthPercent float64       `json:"reserveProductionBandwidthPercent"`
}

type ChainStateCount struct {
	Serving int `json:"serving"`
	Syncing int `json:"syncing"`
	Offline int `json:"offline"`
	Unknown int `json:"unknown"`
}

type ChainImpact struct {
	ChainID          string          `json:"chainId"`
	Version          string          `json:"version"`
	FailedTargetIDs  []string        `json:"failedTargetIds"`
	RemainingTargets []string        `json:"remainingTargetIds"`
	RemainingStates  ChainStateCount `json:"remainingStates"`
	BelowPolicy      bool            `json:"belowPolicy"`
}

type BlastRadius struct {
	ResourceKind      string        `json:"resourceKind"`
	ResourceID        string        `json:"resourceId"`
	FailedTargetIDs   []string      `json:"failedTargetIds"`
	AffectedChainIDs  []string      `json:"affectedChainIds"`
	AffectedTableIDs  []string      `json:"affectedTableIds"`
	ChainImpacts      []ChainImpact `json:"chainImpacts"`
	SecondaryExposure []string      `json:"secondaryExposure,omitempty"`
	Limitations       []string      `json:"limitations,omitempty"`
}

type TargetLoad struct {
	TargetID          string   `json:"targetId"`
	ProjectedReadBPS  Estimate `json:"projectedReadBps"`
	ProjectedWriteBPS Estimate `json:"projectedWriteBps"`
	Utilization       Estimate `json:"utilization"`
	Hotspot           bool     `json:"hotspot"`
}

type RedirectionModelResult struct {
	Model       string       `json:"model"`
	Loads       []TargetLoad `json:"loads"`
	Limitations []string     `json:"limitations,omitempty"`
}

type RedirectionResult struct {
	Blast    BlastRadius              `json:"blast"`
	Models   []RedirectionModelResult `json:"models"`
	Evidence []EvidenceLevel          `json:"evidence"`
}

type RecoveryResult struct {
	TaskID             string   `json:"taskId"`
	EffectiveBandwidth Estimate `json:"effectiveBandwidthBps"`
	RecoverySeconds    Estimate `json:"recoverySeconds"`
	Bottlenecks        []string `json:"bottlenecks,omitempty"`
	Limitations        []string `json:"limitations,omitempty"`
}
