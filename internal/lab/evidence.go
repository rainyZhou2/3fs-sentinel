// Package lab checks the provenance and coverage of evidence for a deployment
// trial. A valid observation can describe an unhealthy cluster.
package lab

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	strict "sigs.k8s.io/json"
)

type Requirements struct {
	Release         string
	RequireRecovery bool
	AllowBuffered   bool
}

type Evidence struct {
	ClusterID           string    `json:"clusterId"`
	Release             string    `json:"release"`
	SnapshotHash        string    `json:"snapshotHash"`
	PolicyHash          string    `json:"policyHash"`
	CheckedAt           time.Time `json:"checkedAt"`
	ValidUntil          time.Time `json:"validUntil"`
	Online              bool      `json:"online"`
	StorageNodes        int       `json:"storageNodes"`
	RDMANodes           int       `json:"rdmaNodes"`
	Targets             int       `json:"targets"`
	NVMeTargets         int       `json:"nvmeTargets"`
	ServingPositions    int       `json:"servingPositions"`
	ClickHousePositions int       `json:"clickHousePositions"`
	ReadMode            string    `json:"readMode"`
	Tasks               int       `json:"tasks"`
	MeasuredTasks       int       `json:"measuredTasks"`
	Reasons             []string  `json:"reasons,omitempty"`
	Passed              bool      `json:"passed"`
}

func (e *Evidence) Block(reason string) {
	e.Passed = false
	if !slices.Contains(e.Reasons, reason) {
		e.Reasons = append(e.Reasons, reason)
	}
}

func Inspect(ctx context.Context, g *graph.Graph, p model.Policy, hash string, req Requirements, at time.Time) (Evidence, error) {
	s := g.Snapshot()
	ph, err := model.CanonicalHash(p)
	if err != nil {
		return Evidence{}, err
	}
	e := Evidence{ClusterID: s.ClusterID, Release: s.Capabilities.Release, SnapshotHash: hash, PolicyHash: ph, CheckedAt: at, ValidUntil: planner.ValidUntil(s, p), Passed: true, Targets: len(s.Targets), Tasks: len(s.Recoveries)}
	if req.Release == "" || req.Release != e.Release {
		e.Block("ReleaseMismatch")
	}
	if !artifact.ValidHash(hash) || !s.Quality.Complete || s.ConfigChangedDuringCapture || len(s.MissingData) != 0 || s.ConfigVersion == "unknown" || s.Capabilities.ConfigVersion != s.ConfigVersion || !s.Capabilities.ChainVersionCapture || len(s.Chains) == 0 || len(s.ChainTables) == 0 || !artifact.ValidHash(s.Capabilities.TopologyFingerprint) {
		e.Block("UnconfirmedTopology")
	}
	if s.CreatedAt.After(at) || !at.Before(e.ValidUntil) || !s.Quality.UsableAt(at, p.Guardrails.SnapshotMaxAge) {
		e.Block("StaleObservation")
	}
	for _, rpc := range []string{"Capabilities", "ListNodes", "ListTargets", "ListChains", "ListChainTables"} {
		if !slices.Contains(s.Capabilities.SupportedRPCs, rpc) {
			e.Block("MissingGatewayRPC")
		}
	}
	if err := e.devices(ctx, s, p, req); err != nil {
		return e, err
	}
	if err := e.traffic(ctx, g, p); err != nil {
		return e, err
	}
	if err := e.progress(ctx, g, p, req); err != nil {
		return e, err
	}
	return e, nil
}

func (e *Evidence) devices(ctx context.Context, s *model.ClusterSnapshot, p model.Policy, req Requirements) error {
	storage := map[string]bool{}
	for _, n := range s.Nodes {
		if strings.EqualFold(n.Role, "storage") {
			storage[n.ID] = true
		}
	}
	e.StorageNodes = len(storage)
	ports := map[string]bool{}
	disks := map[string]string{}
	paths := map[string]bool{}
	seen := map[string]bool{}
	for _, path := range s.Paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		if seen[path.Path] {
			e.Block("RepeatedHealthEvidence")
			continue
		}
		seen[path.Path] = true
		q := path.Quality
		valid := path.State == "Healthy" && q.UsableAt(s.CreatedAt, p.Guardrails.SnapshotMaxAge) && path.ObservedAt.Equal(q.ObservedAt)
		bound := valid && q.Source == "telemetry" && q.RawReference != "" && q.RawReference == s.Capabilities.TopologyFingerprint
		switch path.Path {
		case "ManagementPath":
			paths[path.Path] = valid && q.Source == "admin"
		case "MetadataPath":
			paths[path.Path] = valid && q.Source == "foundationdb/status-json"
		case "ObservabilityPath":
			paths[path.Path] = valid && q.Source == "clickhouse"
		case "DataPath":
			paths[path.Path] = bound
		case "ReadProbe":
			var detail struct {
				Mode string `json:"mode"`
			}
			if issues, err := strict.UnmarshalStrict([]byte(path.Detail), &detail); bound && err == nil && len(issues) == 0 {
				e.ReadMode = detail.Mode
			}
		default:
			if !strings.HasPrefix(path.Path, "NVMe/") && !strings.HasPrefix(path.Path, "RDMA/") {
				continue
			}
			var d telemetry.Device
			if issues, err := strict.UnmarshalStrict([]byte(path.Detail), &d); !bound || err != nil || len(issues) != 0 || d.Observed == nil || !d.Observed.Equal(path.ObservedAt) || d.ID == "" || path.Path != d.Kind+"/"+d.ID || !storage[d.NodeID] || d.Healthy == nil || !*d.Healthy || d.Throughput == nil || *d.Throughput < 0 {
				e.Block("DeviceSampleUnavailable")
				continue
			}
			if d.Kind == "NVMe" {
				disks[d.ID] = d.NodeID
			} else if d.Errors != nil && *d.Errors >= 0 {
				ports[d.NodeID] = true
			} else {
				e.Block("MissingRDMACounters")
			}
		}
	}
	for _, name := range []string{"ManagementPath", "MetadataPath", "DataPath", "ObservabilityPath"} {
		if !paths[name] {
			e.Block(name + "Unavailable")
		}
	}
	if e.ReadMode != "direct" && !(req.AllowBuffered && e.ReadMode == "buffered") {
		e.Block("ReadProbeUnavailable")
	}
	e.RDMANodes = len(ports)
	if e.StorageNodes == 0 || e.RDMANodes != e.StorageNodes {
		e.Block("MissingRDMA")
	}
	for _, t := range s.Targets {
		if storage[t.NodeID] && t.PhysicalDevice != "" && disks[t.PhysicalDevice] == t.NodeID && t.DiskIndex != nil && *t.DiskIndex >= 0 && t.Quality.Source == "admin_cli/list-targets" && t.Quality.UsableAt(s.CreatedAt, p.Guardrails.SnapshotMaxAge) && t.State != model.Unknown && model.NormalizeState(t.RawPublicState) == t.State {
			e.NVMeTargets++
		}
	}
	if e.Targets == 0 || e.NVMeTargets != e.Targets {
		e.Block("UnboundNVMe")
	}
	return nil
}

// A stopped node may lose its device endpoint. Only surviving serving positions
// contribute to a post-fault read comparison.
func CheckFaultTraffic(ctx context.Context, g *graph.Graph, p model.Policy) error {
	s := g.Snapshot()
	e := Evidence{Passed: true, CheckedAt: s.CreatedAt, ValidUntil: planner.ValidUntil(s, p)}
	if err := e.traffic(ctx, g, p); err != nil {
		return err
	}
	if !e.Passed {
		return errors.New(strings.Join(e.Reasons, ", "))
	}
	return nil
}

func (e *Evidence) traffic(ctx context.Context, g *graph.Graph, p model.Policy) error {
	s := g.Snapshot()
	positions, usable, err := g.PositionCoverage(ctx, p)
	if err != nil {
		return err
	}
	e.ServingPositions = positions
	if positions == 0 || usable != positions {
		e.Block("IncompletePositionCoverage")
	}
	for _, c := range s.Chains {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !c.Quality.UsableAt(s.CreatedAt, p.Guardrails.SnapshotMaxAge) {
			e.Block("IncompleteChain")
		}
		for _, tid := range c.OrderedTargetIDs {
			t, _ := g.Target(tid)
			if t.State != model.Serving {
				continue
			}
			m, ok := g.MetricsForChainTarget(c.ID, tid)
			if ok && m.ChainID == c.ID && m.SchemaVersion == "3fs-counters-v1" && m.QueryID == "target-io-v1" && m.Quality.Source == "clickhouse" && m.Aggregation == "counter_delta_per_second_sum" && m.UsableAt(s.CreatedAt, p) {
				e.ClickHousePositions++
			}
		}
	}
	if e.ClickHousePositions != positions {
		e.Block("MissingClickHouse")
	}
	for _, t := range s.Targets {
		if t.State != model.Serving && t.State != model.Syncing {
			continue
		}
		m, ok := g.MetricsForTarget(t.ID)
		if expiry := m.Quality.StaleAfter; !expiry.IsZero() && expiry.Before(e.ValidUntil) {
			e.ValidUntil = expiry
			if !e.CheckedAt.Before(expiry) {
				e.Block("ExpiredBudget")
			}
		}
		if !ok || !m.UsableAt(s.CreatedAt, p) || m.SafeReadBPS == nil || *m.SafeReadBPS <= 0 || m.SafeWriteBPS == nil || *m.SafeWriteBPS <= 0 || !recovery.Production(g, p, t.ID).Known {
			e.Block("UnmeasuredTargetBudget")
		}
	}
	return nil
}

func (e *Evidence) progress(ctx context.Context, g *graph.Graph, p model.Policy, req Requirements) error {
	s := g.Snapshot()
	if req.RequireRecovery && e.Tasks == 0 {
		e.Block("RecoveryNotObserved")
	}
	if len(model.UnmeasuredSyncs(s.Targets, s.Recoveries)) > 0 {
		e.Block("MissingSyncStreams")
	}
	if e.Tasks == 0 {
		return nil
	}
	estimates, err := (recovery.Analyzer{}).Analyze(ctx, g, p, s.Recoveries)
	var budget *recovery.BudgetError
	if errors.As(err, &budget) {
		e.Block("RecoveryBudgetExceeded")
		return nil
	}
	if err != nil {
		return err
	}
	known := map[string]bool{}
	for _, r := range estimates {
		known[r.TaskID] = r.RecoverySeconds.Known && r.EffectiveBandwidth.Known
	}
	for _, t := range s.Recoveries {
		if known[t.ID] && t.Evidence != nil && t.Evidence.Source == model.ProgressSource && t.Evidence.Remaining() != nil && t.PendingSyncBytes != nil && t.NetworkProductionBPS != nil && t.NetworkCapacityBPS.Known {
			e.MeasuredTasks++
		}
	}
	if e.MeasuredTasks != e.Tasks {
		e.Block("MissingMeasuredRecovery")
	}
	return nil
}
