package optimizer

import (
	"math"
	"slices"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func score(g *graph.Graph, p model.Policy, result model.AnalysisResult, changes []model.Chain, index *scoreIndex) Score {
	value := Score{LoadKnown: len(result.Loads) > 0}
	for _, f := range result.Findings {
		switch f.Severity {
		case "critical":
			value.Critical++
		case "warning":
			value.Warning++
		}
	}
	for _, load := range result.Loads {
		value.LoadKnown = value.LoadKnown && load.Utilization.Known
		value.PeakUtilization = max(value.PeakUtilization, load.Utilization.Upper)
	}
	placements := map[string]model.Chain{}
	for _, c := range changes {
		placements[c.ID] = c
	}

	pairs := map[pair]int{}
	redirects := map[pair][2]float64{}
	useUniform := slices.Contains(p.RedistributionModels, "uniform")
	useProportional := slices.Contains(p.RedistributionModels, "proportional")
	var window model.TargetMetrics
	for _, id := range g.Snapshot().SortedChainIDs() {
		old, _ := g.Chain(id)
		c, changed := placements[id]
		if !changed {
			c = old
		}
		ids := c.OrderedTargetIDs
		if len(ids) < 2 {
			value.LoadKnown = false
			return value
		}
		reads := make([]float64, len(ids))
		total := 0.0
		for i, target := range ids {
			if target != old.OrderedTargetIDs[i] {
				value.Changes++
			}
			if i > 0 {
				key := pair{ids[i-1], target}
				value.SharedRecoveryPairs += pairs[key]
				pairs[key]++
			}
			m, ok := g.MetricsForChainTarget(c.ID, old.OrderedTargetIDs[i])
			if window.WindowEnd.IsZero() {
				window = m
			}
			aggregate, _ := g.MetricsForTarget(target)
			if !ok || !m.UsableAt(g.Snapshot().CreatedAt, p) || !m.Aligned(window) || !m.Aligned(aggregate) {
				value.LoadKnown = false
				return value
			}
			reads[i] = *m.ReadBPS
			total += reads[i]
		}
		if math.IsInf(total, 0) {
			value.LoadKnown = false
			return value
		}
		for i, failed := range ids {
			node, _ := g.Target(failed)
			for j, target := range ids {
				if i == j {
					continue
				}
				k := pair{node.NodeID, target}
				existing := redirects[k]
				uniform := reads[i] / float64(len(ids)-1)
				proportional := uniform
				if total > reads[i] {
					proportional = reads[i] * (reads[j] / (total - reads[i]))
				}
				if useUniform {
					existing[0] += uniform
				}
				if useProportional {
					existing[1] += proportional
				}
				if math.IsInf(existing[0], 0) || math.IsInf(existing[1], 0) {
					value.LoadKnown = false
					return value
				}
				redirects[k] = existing
				value.PeakRedirectedReadBPS = max(value.PeakRedirectedReadBPS, existing[0], existing[1])
			}
		}
	}
	if index != nil {
		index.build(pairs, redirects, result.Loads)
	}
	return value
}

func better(a, b Score) bool {
	if a.Critical != b.Critical {
		return a.Critical < b.Critical
	}
	if a.Warning != b.Warning {
		return a.Warning < b.Warning
	}
	if a.PeakUtilization != b.PeakUtilization {
		return a.PeakUtilization < b.PeakUtilization
	}
	if a.PeakRedirectedReadBPS != b.PeakRedirectedReadBPS {
		return a.PeakRedirectedReadBPS < b.PeakRedirectedReadBPS
	}
	if a.SharedRecoveryPairs != b.SharedRecoveryPairs {
		return a.SharedRecoveryPairs < b.SharedRecoveryPairs
	}
	return a.Changes < b.Changes
}
