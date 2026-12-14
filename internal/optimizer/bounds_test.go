package optimizer

import (
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestScoreBoundNeverDiscardsAnImprovement(t *testing.T) {
	now := time.Unix(1700000000, 0)
	q := model.DataQuality{Complete: true, MappingVersion: model.StateMappingV1, ObservedAt: now}
	p := model.DefaultPolicy("lab")
	s := &model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "lab", ConfigVersion: "1", ObservedAt: now, CreatedAt: now, Quality: q}
	ids := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}
	for _, id := range ids {
		s.Nodes = append(s.Nodes, model.ServiceNode{ID: id, Quality: q})
		s.Targets = append(s.Targets, model.Target{ID: id, NodeID: id, PhysicalDevice: id, State: model.Serving, Quality: q})
	}
	analysis := model.AnalysisResult{}
	for i, id := range ids {
		read := float64(i+1) * 1.03
		s.Metrics = append(s.Metrics, model.TargetMetrics{TargetID: id, WindowStart: now.Add(-p.BaselineWindow), WindowEnd: now, Quality: q, ReadBPS: &read, WriteBPS: &read, Aggregation: "mean", SchemaVersion: "1"})
		analysis.Loads = append(analysis.Loads, model.TargetLoad{TargetID: id, Utilization: model.Estimate{Known: true, Upper: 0.5}})
	}
	for i, targets := range [][]string{ids[:3], ids[3:6], ids[6:], ids[:3], ids[:3]} {
		c := model.Chain{ID: ids[i], OrderedTargetIDs: targets, Version: "1", Quality: q}
		s.Chains = append(s.Chains, c)
		for j, id := range targets {
			m := s.Metrics[j]
			m.TargetID = id
			m.ChainID = c.ID
			s.Metrics = append(s.Metrics, m)
		}
	}
	// Keep the synthetic position loads unchanged and reconcile their physical totals.
	totals := map[string]float64{}
	for _, m := range s.Metrics[len(ids):] {
		totals[m.TargetID] += *m.ReadBPS
	}
	for i, id := range ids {
		total := totals[id]
		s.Metrics[i].ReadBPS, s.Metrics[i].WriteBPS = &total, &total
	}
	g, err := graph.Build(s)
	if err != nil {
		t.Fatal(err)
	}
	var index scoreIndex
	base := score(g, p, analysis, nil, &index)
	uniform := p
	uniform.RedistributionModels = []string{"uniform"}
	var limited scoreIndex
	single := score(g, uniform, analysis, nil, &limited)
	if !single.LoadKnown || single.PeakRedirectedReadBPS >= base.PeakRedirectedReadBPS || len(limited.redirects) == 0 || limited.redirects[0].value != single.PeakRedirectedReadBPS {
		t.Fatalf("optimizer used unselected redistribution model: %+v vs %+v", single, base)
	}
	if !base.LoadKnown {
		t.Fatal(base)
	}
	found := false
	for _, a := range s.Chains[:2] {
		for _, b := range s.Chains[2:] {
			for i, left := range a.OrderedTargetIDs {
				for j, right := range b.OrderedTargetIDs {
					if left == right {
						continue
					}
					changes := []model.Chain{replace(a, i, right), replace(b, j, left)}
					if g.ValidatePlacement(changes[0], p) != nil || g.ValidatePlacement(changes[1], p) != nil {
						continue
					}
					exact := score(g, p, analysis, changes, nil)
					lower := index.bound(g, base, changes)
					if !exact.LoadKnown || better(exact, lower) || lower.SharedRecoveryPairs != exact.SharedRecoveryPairs || lower.Changes != exact.Changes {
						t.Fatalf("invalid bound %+v for %+v", lower, exact)
					}
					if better(exact, base) {
						found = true
					}
				}
			}
		}
	}
	if !found {
		t.Fatal("no improving candidate tested")
	}
}
