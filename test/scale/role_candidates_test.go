package main

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func BenchmarkRoleCandidates(b *testing.B) {
	for range b.N {
		s, m := captureFull(b, fullAdmin{shape{Nodes: 128, Chains: 100000, Workloads: 5000}})
		blocked := roleSchedule(b, s, m.ContentHash, maintenance.Request{Nodes: []string{"0"}, MaxBatch: 1, MaxEvaluations: 3})
		if blocked.Complete || len(blocked.Batches) != 0 || len(blocked.Blocked) != 1 || blocked.ScreenedRoleChains != 1563 || blocked.Evaluations != 3 {
			b.Fatal("unexpected role-risk screening", blocked.Evaluations, blocked.ScreenedRoleChains)
		}
		a := blocked.Blocked[0].Alternative
		if a == nil || a.TotalChains != 1563 || a.TotalGroups < 2 || a.NextOffset != maintenance.DefaultRoleLimit || a.UnevaluatedChains != 0 || len(a.Candidates) != 2 || a.Chains != nil {
			b.Fatal("expected a bounded page and two full placements")
		}
		for i, c := range a.Candidates {
			if c.Hash == "" || c.ChangedPositions != (2+i)*a.TotalChains || len(c.ReadChanges) != 2 || c.Status != "RequiresObservedPlacement" {
				b.Fatal("missing full simulation", c)
			}
			for _, change := range c.ReadChanges {
				if change.Delta == nil || *change.Delta != 0 {
					b.Fatal("equal measured positions changed peak read")
				}
			}
		}
		b.ReportMetric(float64(a.TotalGroups), "groups/op")
		b.ReportMetric(float64(a.TotalChains), "roleRisks/op")

		// Every position has equal measured traffic. Change only the ordering
		// of disjoint chains in independent observations of the same topology.
		g, err := graph.Build(s)
		if err != nil {
			b.Fatal(err)
		}
		project := func(interior []string) maintenance.Schedule {
			next := s.Clone()
			for _, c := range next.Chains {
				ids := c.OrderedTargetIDs
				for _, i := range []int{0, 2} {
					t, _ := g.Target(ids[i])
					if slices.Contains(interior, t.NodeID) {
						ids[i], ids[1] = ids[1], ids[i]
					}
				}
			}
			manifest, err := artifact.WriteSnapshot(filepath.Join(b.TempDir(), "interior"), next)
			if err != nil {
				b.Fatal(err)
			}
			if manifest.ContentHash == m.ContentHash {
				b.Fatal("placement hash unchanged")
			}
			return roleSchedule(b, next, manifest.ContentHash, maintenance.Request{Nodes: []string{"64", "0"}, Secondary: "32", MaxBatch: 2, MaxEvaluations: 4})
		}
		stress := project([]string{"0", "64"})
		if stress.Complete || len(stress.Blocked) != 2 {
			b.Fatal("unresolved secondary role risk did not block")
		}
		for _, batch := range stress.Blocked {
			if batch.Secondary == nil || batch.Secondary.Feasible || !slices.ContainsFunc(batch.Secondary.Stages, func(s model.MaintenanceStage) bool {
				return slices.Contains(s.Reasons, "HeadOrTailRoleRisk")
			}) {
				b.Fatal("missing secondary conflict", batch.Secondary)
			}
		}
		ok := project([]string{"0", "32", "64"})
		if !ok.Complete || len(ok.Batches) != 1 || !slices.Equal(ok.Batches[0].Nodes, []string{"0", "64"}) || ok.Evaluations != 4 || ok.Batches[0].Secondary == nil || !ok.Batches[0].Secondary.Feasible {
			b.Fatal("disjoint maintenance and secondary scenario failed", ok)
		}
	}
}

func roleSchedule(b *testing.B, s *model.ClusterSnapshot, hash string, r maintenance.Request) maintenance.Schedule {
	b.Helper()
	g, err := graph.Build(s)
	if err != nil {
		b.Fatal(err)
	}
	in, err := maintenance.Baseline(s, hash, model.DefaultPolicy("scale"), s.CreatedAt)
	if err != nil {
		b.Fatal(err)
	}
	report, err := maintenance.Build(b.Context(), g, in, r)
	if err != nil {
		b.Fatal(err)
	}
	return report
}
