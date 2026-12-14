package main

import (
	"context"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/optimizer"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func BenchmarkTableCandidates100(b *testing.B) {
	b.StopTimer()
	ctx, cancel := context.WithTimeout(b.Context(), 10*time.Minute)
	defer cancel()
	data := shape{Nodes: 128, Chains: 100000, Workloads: 5000}
	s, err := (snapshot.Builder{Providers: []provider.Provider{data}, Now: epoch}).Build(ctx, "scale")
	if err != nil {
		b.Fatal(err)
	}
	present := map[string]bool{}
	aggregate := map[string]model.TargetMetrics{}
	for _, m := range s.Metrics {
		if m.ChainID != "" {
			present[m.ChainID] = true
		} else {
			aggregate[m.TargetID] = m
		}
	}
	table := s.ChainTables[0]
	one := 1.0
	for _, c := range s.Chains {
		if present[c.ID] {
			continue
		}
		for _, id := range c.OrderedTargetIDs {
			m := aggregate[id]
			m.ChainID = c.ID
			m.ReadBPS, m.WriteBPS = &one, &one
			m.SafeReadBPS, m.SafeWriteBPS, m.BackgroundRead, m.BackgroundWrite = nil, nil, nil, nil
			s.Metrics = append(s.Metrics, m)
		}
	}
	manifest, err := artifact.WriteSnapshot(b.TempDir()+"/snapshot", s)
	if err != nil {
		b.Fatal(err)
	}
	p := model.DefaultPolicy(s.ClusterID)
	hash, err := model.CanonicalHash(p)
	if err != nil {
		b.Fatal(err)
	}
	in := model.SimulationInput{Policy: p, PolicyHash: hash, SnapshotHash: manifest.ContentHash, SimulatorVersion: simulator.Version, ChainConfigVersion: s.ConfigVersion}
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()
	for range b.N {
		result, err := (optimizer.Optimizer{}).OptimizeTable(ctx, s, in, table.ID, table.Version, 100)
		if err != nil {
			b.Fatal(err)
		}
		if result.Pruned+result.Simulated != 100 || result.Evaluated != 100 || !result.BaselineScore.LoadKnown {
			b.Fatalf("evaluated %d, limitations %v", result.Evaluated, result.Limitations)
		}
		b.ReportMetric(float64(result.Pruned), "pruned/op")
		b.ReportMetric(float64(result.Simulated), "simulations/op")
		b.ReportMetric(float64(result.Evaluated), "candidates/op")
	}
}
