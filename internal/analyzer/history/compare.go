package history

import (
	"math"
	"strconv"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Delta struct {
	AtRiskChains     int     `json:"atRiskChains"`
	CriticalFindings int     `json:"criticalFindings"`
	RecoveryTasks    int     `json:"recoveryTasks"`
	RemainingBytes   string  `json:"remainingBytes,omitempty"`
	PeakReadBPS      float64 `json:"peakReadBps"`
	PeakWriteBPS     float64 `json:"peakWriteBps"`
	PeakUtilization  float64 `json:"peakUtilization"`
}

func routingKnown(g *graph.Graph, p model.Policy) bool {
	s := g.Snapshot()
	if len(s.Chains) == 0 || len(s.ChainTables) == 0 || !s.Capabilities.ChainVersionCapture || s.ConfigChangedDuringCapture || s.ConfigVersion == "unknown" || s.ConfigVersion != s.Capabilities.ConfigVersion {
		return false
	}
	age := p.Guardrails.SnapshotMaxAge
	for _, c := range s.Chains {
		if !c.Quality.UsableAt(s.CreatedAt, age) {
			return false
		}
		for _, id := range c.OrderedTargetIDs {
			t, ok := g.Target(id)
			n, found := g.Node(t.NodeID)
			if !ok || !found || t.State == model.Unknown || !t.Quality.UsableAt(s.CreatedAt, age) || !n.Quality.UsableAt(s.CreatedAt, age) {
				return false
			}
		}
	}
	for _, t := range s.ChainTables {
		if !t.Quality.UsableAt(s.CreatedAt, age) || len(t.ChainIDs) == 0 {
			return false
		}
	}
	return true
}

func (o *Observation) recovery(s *model.ClusterSnapshot, a model.AnalysisResult) {
	if len(model.UnmeasuredSyncs(s.Targets, s.Recoveries)) > 0 {
		o.MissingReasons = append(o.MissingReasons, "MissingRecoveryTask")
		return
	}
	if len(s.Recoveries) == 0 {
		return
	}
	var sum uint64
	for _, task := range s.Recoveries {
		if task.PendingSyncBytes == nil || math.MaxUint64-sum < *task.PendingSyncBytes {
			o.MissingReasons = append(o.MissingReasons, "UnknownRemainingBytes")
			return
		}
		sum += *task.PendingSyncBytes
	}
	if len(s.MissingData) == 0 && s.Quality.Complete {
		o.RemainingBytes = &sum
	}
	if len(a.Recovery) != len(s.Recoveries) {
		return
	}
	var seconds float64
	for _, r := range a.Recovery {
		if !r.RecoverySeconds.Known {
			o.MissingReasons = append(o.MissingReasons, "UnknownRecoveryTime")
			return
		}
		seconds = max(seconds, r.RecoverySeconds.Upper)
	}
	o.MaxRecoverySeconds = &seconds
}

func (o *Observation) loads(a model.AnalysisResult) {
	if len(a.Loads) == 0 {
		o.MissingReasons = append(o.MissingReasons, "NoMeasuredLoad")
		return
	}
	var read, write, utilization float64
	for _, load := range a.Loads {
		if !load.Utilization.Known || !load.ProjectedReadBPS.Known || !load.ProjectedWriteBPS.Known {
			o.MissingReasons = append(o.MissingReasons, "UnknownLoadOrCapacity")
			return
		}
		read = max(read, load.ProjectedReadBPS.Upper)
		write = max(write, load.ProjectedWriteBPS.Upper)
		utilization = max(utilization, load.Utilization.Upper)
	}
	o.PeakReadBPS, o.PeakWriteBPS, o.PeakUtilization = &read, &write, &utilization
}

func compare(o *Observation, prior Observation, before, after *graph.Graph) {
	a, b := before.Snapshot(), after.Snapshot()
	if a.ConfigVersion != b.ConfigVersion {
		o.VersionChanges = append(o.VersionChanges, "ConfigVersion")
	}
	if a.Capabilities.Release != b.Capabilities.Release {
		o.VersionChanges = append(o.VersionChanges, "Release")
	}
	if !before.SamePlacement(after) {
		o.VersionChanges = append(o.VersionChanges, "PlacementOrTableVersion")
	}
	for _, chain := range a.Chains {
		if next, ok := after.Chain(chain.ID); !ok || chain.Version != next.Version {
			o.VersionChanges = append(o.VersionChanges, "ChainVersion")
			break
		}
	}
	contractChanged, windowStalled := false, false
	for _, t := range a.Targets {
		if len(before.ChainsForTarget(t.ID)) == 0 {
			continue
		}
		if !before.SameTrafficContract(after, t.ID) {
			contractChanged = true
		}
		old, ok := before.MetricsForTarget(t.ID)
		next, found := after.MetricsForTarget(t.ID)
		if !ok || !found {
			continue
		}
		if !next.WindowStart.After(old.WindowStart) || !next.WindowEnd.After(old.WindowEnd) {
			windowStalled = true
		}
	}
	if contractChanged {
		o.VersionChanges = append(o.VersionChanges, "TrafficContract")
	}
	if windowStalled {
		o.VersionChanges = append(o.VersionChanges, "TrafficWindowNotAdvanced")
	}
	if len(o.VersionChanges) > 0 || !o.Complete || !prior.Complete {
		return
	}
	d := &Delta{AtRiskChains: o.AtRiskChains - prior.AtRiskChains, CriticalFindings: o.CriticalFindings - prior.CriticalFindings, RecoveryTasks: o.RecoveryTasks - prior.RecoveryTasks,
		PeakReadBPS: *o.PeakReadBPS - *prior.PeakReadBPS, PeakWriteBPS: *o.PeakWriteBPS - *prior.PeakWriteBPS, PeakUtilization: *o.PeakUtilization - *prior.PeakUtilization}
	if o.RemainingBytes != nil && prior.RemainingBytes != nil {
		current, last := *o.RemainingBytes, *prior.RemainingBytes
		if current >= last {
			d.RemainingBytes = strconv.FormatUint(current-last, 10)
		} else {
			d.RemainingBytes = "-" + strconv.FormatUint(last-current, 10)
		}
	}
	o.Delta = d
}
