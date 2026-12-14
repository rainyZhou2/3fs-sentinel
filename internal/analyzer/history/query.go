package history

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/workload"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

const MaxObservations = 32

type Options struct {
	ClusterID    string `json:"clusterId,omitempty"`
	NodeID       string `json:"nodeId,omitempty"`
	WorkloadID   string `json:"workloadId,omitempty"`
	AffectedOnly bool   `json:"affectedOnly"`
	Offset       int    `json:"offset"`
	Limit        int    `json:"limit"`
}

func (o Options) Validate() error {
	if o.Offset < 0 || o.Offset > 2_000_000 || o.Limit < 0 || o.Limit > 100 || o.AffectedOnly && o.NodeID == "" {
		return errors.New("invalid workload page or missing exposure node")
	}
	if !validLabels(o.ClusterID, o.NodeID, o.WorkloadID) {
		return errors.New("invalid cluster, workload or node ID")
	}
	return nil
}

func validLabels(values ...string) bool {
	for _, v := range values {
		if len(v) > 512 || !utf8.ValidString(v) || strings.TrimSpace(v) != v || strings.IndexFunc(v, unicode.IsControl) >= 0 {
			return false
		}
	}
	return true
}

type Report struct {
	ClusterID        string        `json:"clusterId"`
	PolicyName       string        `json:"policyName"`
	PolicyClusterRef string        `json:"policyClusterRef"`
	PolicyHash       string        `json:"policyHash"`
	Recomputed       bool          `json:"recomputed"`
	Options          Options       `json:"options"`
	Frames           []Observation `json:"frames"`
}

type Observation struct {
	DeviceDifferenceCount int                `json:"deviceDifferenceCount"`
	DeviceDifferences     []DeviceDifference `json:"deviceDifferences,omitempty"`
	SnapshotHash          string             `json:"snapshotHash"`
	ObservedAt            time.Time          `json:"observedAt"`
	ConfigVersion         string             `json:"configVersion"`
	Release               string             `json:"release,omitempty"`
	Complete              bool               `json:"complete"`
	MissingReasons        []string           `json:"missingReasons,omitempty"`
	VersionChanges        []string           `json:"versionChanges,omitempty"`
	AtRiskChains          int                `json:"atRiskChains"`
	CriticalFindings      int                `json:"criticalFindings"`
	NewFindings           int                `json:"newFindings"`
	ResolvedFindings      int                `json:"resolvedFindings"`
	UnconfirmedFindings   int                `json:"unconfirmedFindings"`
	RecoveryTasks         int                `json:"recoveryTasks"`
	RemainingBytes        *uint64            `json:"remainingBytes,omitempty"`
	MaxRecoverySeconds    *float64           `json:"maxRecoverySeconds,omitempty"`
	PeakReadBPS           *float64           `json:"peakReadBps,omitempty"`
	PeakWriteBPS          *float64           `json:"peakWriteBps,omitempty"`
	PeakUtilization       *float64           `json:"peakUtilization,omitempty"`
	Delta                 *Delta             `json:"delta,omitempty"`
	WorkloadCount         int                `json:"workloadCount"`
	WorkloadStatus        string             `json:"workloadStatus"`
	ExposureStatus        string             `json:"exposureStatus"`
	AffectedWorkloads     int                `json:"affectedWorkloads"`
	UnknownMappings       int                `json:"unknownMappings"`
	WorkloadTotal         int                `json:"workloadTotal"`
	Workloads             []Job              `json:"workloads"`
	NextOffset            int                `json:"nextOffset,omitempty"`
}

// Query requires a verified immutable graph and its content hash at each
// index. Each adjacent comparison uses the same explicitly supplied policy.
func Query(ctx context.Context, p model.Policy, opts Options, count int, load func(context.Context, int) (*graph.Graph, string, error)) (Report, error) {
	if count < 1 || count > MaxObservations || load == nil {
		return Report{}, fmt.Errorf("expected 1..%d verified snapshots", MaxObservations)
	}
	if err := p.Validate(); err != nil {
		return Report{}, err
	}
	if !validLabels(p.Name, p.ClusterRef) {
		return Report{}, errors.New("invalid policy name or cluster reference")
	}
	if err := opts.Validate(); err != nil {
		return Report{}, err
	}
	if opts.Limit == 0 {
		opts.Limit = 20
	}
	hash, err := model.CanonicalHash(p)
	if err != nil {
		return Report{}, err
	}
	out := Report{ClusterID: opts.ClusterID, PolicyClusterRef: p.ClusterRef, PolicyName: p.Name, PolicyHash: hash, Recomputed: true, Options: opts}
	var timeline Timeline
	var versionBoundary bool
	var previous *graph.Graph
	seen := make(map[string]bool, count)
	for i := range count {
		if err := ctx.Err(); err != nil {
			return Report{}, err
		}
		g, id, err := load(ctx, i)
		if err != nil {
			return Report{}, fmt.Errorf("load observation %d: %w", i+1, err)
		}
		if g == nil || g.Snapshot() == nil || id == "" || seen[id] || out.ClusterID != "" && g.Snapshot().ClusterID != out.ClusterID ||
			previous != nil && !g.Snapshot().ObservedAt.After(previous.Snapshot().ObservedAt) {
			return Report{}, fmt.Errorf("observation %d requires distinct snapshots of one cluster in increasing time order", i+1)
		}
		out.ClusterID = g.Snapshot().ClusterID
		seen[id] = true
		observation, result, err := observe(ctx, g, id, p)
		if err != nil {
			return Report{}, err
		}
		observation.compareDevices(previous, g, opts)
		if previous != nil {
			compare(&observation, out.Frames[i-1], previous, g)
			versionBoundary = versionBoundary || len(observation.VersionChanges) > 0
			if versionBoundary && observation.Complete {
				timeline = Timeline{}
				versionBoundary = false
			}
		}
		// A missing load, invalid position or unconfirmed version cannot
		// resolve a finding reported in a previous observation.
		view := *g.Snapshot()
		view.Quality.Complete = observation.Complete
		frame, err := timeline.Observe(&view, id, result)
		if err != nil {
			return Report{}, err
		}
		if len(timeline.risks)+len(timeline.state) > 1_000_000 {
			return Report{}, errors.New("history state exceeds one million items")
		}
		observation.NewFindings = len(frame.New)
		observation.ResolvedFindings = len(frame.Resolved)
		observation.UnconfirmedFindings = len(frame.Unconfirmed)
		if err := observation.jobs(ctx, g, p, result.Workload, opts); err != nil {
			return Report{}, err
		}
		out.Frames = append(out.Frames, observation)
		previous = g
	}
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	return out, nil
}

func observe(ctx context.Context, g *graph.Graph, id string, p model.Policy) (Observation, model.AnalysisResult, error) {
	s := g.Snapshot()
	o := Observation{SnapshotHash: id, ObservedAt: s.ObservedAt, ConfigVersion: s.ConfigVersion, Release: s.Capabilities.Release, RecoveryTasks: len(s.Recoveries)}
	if !validLabels(id, s.ClusterID, s.ConfigVersion, s.Capabilities.Release) {
		return o, model.AnalysisResult{}, errors.New("invalid observation labels")
	}
	a, err := (analyzer.Runner{}).Run(ctx, g, p, nil)
	var budget *recovery.BudgetError
	if errors.As(err, &budget) {
		// Recovery can stop projection before the shared workload analysis runs.
		if err := workload.CheckBudget(ctx, s); err != nil {
			return o, model.AnalysisResult{}, err
		}
		o.MissingReasons = append(o.MissingReasons, "RecoveryBudgetExceeded")
		a, err = (analyzer.Runner{}).ObserveTopology(ctx, g, p)
		chains := map[string]bool{}
		for _, f := range a.Findings {
			if f.ChainID != "" {
				chains[f.ChainID] = true
			}
		}
		a.AtRiskChains = len(chains)
	}
	if err != nil {
		return o, a, err
	}
	o.AtRiskChains = a.AtRiskChains
	for _, f := range a.Findings {
		if f.Severity == "critical" {
			o.CriticalFindings++
		}
	}
	age := p.Guardrails.SnapshotMaxAge
	if !s.Quality.UsableAt(s.CreatedAt, age) || s.Stale(s.CreatedAt) || s.ObservedAt.After(s.CreatedAt) || s.CreatedAt.Sub(s.ObservedAt) > age || len(s.MissingData) > 0 {
		o.MissingReasons = append(o.MissingReasons, "IncompleteOrStaleSnapshot")
	}
	if !routingKnown(g, p) {
		o.MissingReasons = append(o.MissingReasons, "UnconfirmedPlacement")
	}
	positions, usable, err := g.PositionCoverage(ctx, p)
	if err != nil {
		return o, a, err
	}
	if positions == 0 || positions != usable {
		o.MissingReasons = append(o.MissingReasons, "IncompletePositionCoverage")
	}
	o.recovery(s, a)
	o.loads(a)
	o.Complete = len(o.MissingReasons) == 0
	return o, a, nil
}
