package redirection

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/blastradius"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Analyzer struct{}

func (a Analyzer) Analyze(ctx context.Context, g *graph.Graph, p model.Policy, kind, id string) (model.RedirectionResult, error) {
	blast, err := (blastradius.Analyzer{}).Analyze(ctx, g, p, kind, id)
	if err != nil {
		return model.RedirectionResult{}, err
	}
	return a.analyze(ctx, g, p, blast)
}
func (a Analyzer) analyze(ctx context.Context, g *graph.Graph, p model.Policy, blast model.BlastRadius) (model.RedirectionResult, error) {
	result, _, err := a.Project(ctx, g, p, &blast)
	return result, err
}

func (Analyzer) Project(ctx context.Context, g *graph.Graph, p model.Policy, blast *model.BlastRadius) (model.RedirectionResult, []model.RecoveryResult, error) {
	result := model.RedirectionResult{Evidence: []model.EvidenceLevel{model.TopologyDerived}}
	if err := p.Validate(); err != nil {
		return result, nil, err
	}
	names := []string{"baseline"}
	if blast != nil {
		result.Blast = *blast
		names = []string{"proportional", "uniform"}
	}
	var estimates []model.RecoveryResult
	for _, name := range names {
		scenario, recovered, err := projectScenario(ctx, g, p, blast, name)
		if err != nil {
			return result, nil, err
		}
		result.Models = append(result.Models, scenario)
		estimates = envelope(estimates, recovered)
		for _, load := range scenario.Loads {
			if load.ProjectedReadBPS.Known {
				result.Evidence = []model.EvidenceLevel{model.TopologyDerived, model.MetricEstimated}
				break
			}
		}
	}
	return result, estimates, nil
}

func projectScenario(ctx context.Context, g *graph.Graph, p model.Policy, blast *model.BlastRadius, name string) (model.RedirectionModelResult, []model.RecoveryResult, error) {
	scenario := model.RedirectionModelResult{Model: name}
	production := map[string]recovery.Load{}
	snapshot := g.Snapshot()
	failed := map[string]bool{}
	if blast == nil {
		for _, target := range snapshot.Targets {
			if target.State == model.Serving && len(g.ChainsForTarget(target.ID)) > 0 {
				production[target.ID] = recovery.Production(g, p, target.ID)
			}
		}
	} else {
		for _, id := range blast.FailedTargetIDs {
			failed[id] = true
		}
		var window model.TargetMetrics
		aligned := true
		for _, impact := range blast.ChainImpacts {
			if err := ctx.Err(); err != nil {
				return scenario, nil, err
			}
			recipients := []string{}
			weights := map[string]float64{}
			total, lost := 0.0, 0.0
			complete := true
			chain, _ := g.Chain(impact.ChainID)
			for _, id := range chain.OrderedTargetIDs {
				target, _ := g.Target(id)
				if !failed[id] && target.State != model.Serving {
					continue
				}
				if !failed[id] {
					recipients = append(recipients, id)
				}
				m, ok := g.MetricsForChainTarget(chain.ID, id)
				if !ok || !m.UsableAt(snapshot.CreatedAt, p) {
					complete = false
					reason := g.MetricIssue(id)
					if reason == "" {
						reason = "lacks an aligned read/write baseline"
					}
					scenario.Limitations = append(scenario.Limitations, fmt.Sprintf("chain %s target %s %s", chain.ID, id, reason))
					continue
				}
				if window.WindowEnd.IsZero() {
					window = m
				}
				if !window.Aligned(m) {
					aligned = false
				}
				if failed[id] {
					lost += *m.ReadBPS
				} else {
					total += *m.ReadBPS
					weights[id] = *m.ReadBPS
				}
			}
			if len(recipients) == 0 {
				scenario.Limitations = append(scenario.Limitations, "chain "+chain.ID+" has no serving redirection target")
				continue
			}
			if complete && name == "proportional" && total == 0 {
				scenario.Limitations = append(scenario.Limitations, "chain "+chain.ID+" proportional baseline is zero; redistributed uniformly")
			}
			for _, id := range recipients {
				load, ok := production[id]
				if !ok {
					load = recovery.Production(g, p, id)
				}
				aggregate, measured := g.MetricsForTarget(id)
				if measured && !window.WindowEnd.IsZero() && !aggregate.Aligned(window) {
					aligned = false
				}
				load.Known = load.Known && complete && !math.IsInf(total, 0)
				weight := 1 / float64(len(recipients))
				if name == "proportional" && total > 0 {
					weight = weights[id] / total
				}
				load.Read += lost * weight
				load.Known = load.Known && !math.IsInf(load.Read, 0) && !math.IsNaN(load.Read)
				production[id] = load
			}
		}
		if !aligned {
			scenario.Limitations = append(scenario.Limitations, "inconsistent metric window, aggregation or schema")
			for id := range production {
				production[id] = recovery.Load{}
			}
		}
	}
	for _, task := range snapshot.Recoveries {
		for _, id := range []string{task.SourceTargetID, task.DestinationTargetID} {
			if target, _ := g.Target(id); failed[id] && target.State != model.Syncing {
				production[id] = recovery.Load{}
			} else if _, ok := production[id]; !ok {
				production[id] = recovery.Production(g, p, id)
			}
		}
	}
	projection, err := (recovery.Analyzer{}).Project(ctx, g, p, snapshot.Recoveries, production)
	if err != nil {
		return scenario, nil, err
	}
	for _, r := range projection.Results {
		if !r.EffectiveBandwidth.Known {
			for _, task := range snapshot.Recoveries {
				production[task.SourceTargetID] = recovery.Load{}
				production[task.DestinationTargetID] = recovery.Load{}
			}
			break
		}
	}
	ids := make([]string, 0, len(production))
	for id := range production {
		if target, _ := g.Target(id); !failed[id] || target.State == model.Syncing {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return scenario, nil, err
		}
		base, peak := production[id], projection.Peak[id]
		m, _ := g.MetricsForTarget(id)
		load := model.TargetLoad{TargetID: id}
		load.ProjectedReadBPS = estimate(base.Read+peak.Read, base.Known, "B/s", "target baseline + background + redirected reads + peak recovery reads")
		load.ProjectedWriteBPS = estimate(base.Write+peak.Write, base.Known, "B/s", "target baseline + background + peak recovery writes")
		known := load.ProjectedReadBPS.Known && load.ProjectedWriteBPS.Known && m.SafeReadBPS != nil && *m.SafeReadBPS > 0 && m.SafeWriteBPS != nil && *m.SafeWriteBPS > 0
		utilization := 0.0
		if known {
			utilization = max(load.ProjectedReadBPS.Upper / *m.SafeReadBPS, load.ProjectedWriteBPS.Upper / *m.SafeWriteBPS)
		}
		load.Utilization = estimate(utilization, known, "ratio", "max(projected read/safe read, projected write/safe write)")
		load.Hotspot = load.Utilization.Known && load.Utilization.Upper > p.Guardrails.MaxProjectedTargetUtilization
		if !load.Utilization.Known {
			scenario.Limitations = append(scenario.Limitations, "target "+id+" lacks a complete load or measured read/write budget")
		}
		scenario.Loads = append(scenario.Loads, load)
	}
	sort.Strings(scenario.Limitations)
	scenario.Limitations = slices.Compact(scenario.Limitations)
	return scenario, projection.Results, nil
}

func estimate(value float64, known bool, unit, method string) model.Estimate {
	if !known || math.IsInf(value, 0) || math.IsNaN(value) {
		return model.Estimate{Unit: unit, Method: method, Confidence: "Unknown"}
	}
	return model.Estimate{Known: true, Lower: value, Upper: value, Unit: unit, Method: method, Confidence: "MetricEstimated"}
}

func envelope(current, next []model.RecoveryResult) []model.RecoveryResult {
	if len(current) == 0 {
		return next
	}
	for i, n := range next {
		r := &current[i]
		if !n.RecoverySeconds.Known {
			*r = n
			continue
		}
		if !r.RecoverySeconds.Known {
			continue
		}
		r.EffectiveBandwidth.Lower = min(r.EffectiveBandwidth.Lower, n.EffectiveBandwidth.Lower)
		r.EffectiveBandwidth.Upper = max(r.EffectiveBandwidth.Upper, n.EffectiveBandwidth.Upper)
		r.RecoverySeconds.Lower = min(r.RecoverySeconds.Lower, n.RecoverySeconds.Lower)
		r.RecoverySeconds.Upper = max(r.RecoverySeconds.Upper, n.RecoverySeconds.Upper)
		r.Bottlenecks = append(r.Bottlenecks, n.Bottlenecks...)
		sort.Strings(r.Bottlenecks)
		r.Bottlenecks = slices.Compact(r.Bottlenecks)
	}
	return current
}
