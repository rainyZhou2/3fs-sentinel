package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func BenchmarkFullMaintenanceReplay(b *testing.B) {
	for range b.N {
		s, m := captureFull(b, fullAdmin{shape{Nodes: 128, Chains: 100000, Workloads: 5000}})
		in, err := maintenance.Baseline(s, m.ContentHash, model.DefaultPolicy("scale"), s.CreatedAt)
		if err != nil {
			b.Fatal(err)
		}
		in.Actions = []model.Action{{Type: model.EvaluateMaintenance, ResourceID: "0"}}
		ctx, cancel := context.WithTimeout(b.Context(), time.Minute)
		result, err := (simulator.Simulator{}).Simulate(ctx, s, in)
		cancel()
		if err != nil || result.FeasibleByModel || result.Maintenance == nil || result.Maintenance.RoleRisks != 1563 || len(result.Candidate.Blast.AffectedChainIDs) != 2344 {
			b.Fatal("unexpected maintenance result", err)
		}
		dir := filepath.Join(b.TempDir(), "analysis")
		meta, err := artifact.WriteAnalysis(dir, &result)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportMetric(float64(meta.Sections[0].Bytes), "analysisBytes/op")
		stored, err := artifact.ReadAnalysis(dir, artifact.DefaultLimits())
		if err != nil {
			b.Fatal(err)
		}
		ctx, cancel = context.WithTimeout(b.Context(), time.Minute)
		replay, err := (simulator.Simulator{}).Simulate(ctx, s, stored.Input)
		cancel()
		if err != nil {
			b.Fatal(err)
		}
		got, err := model.CanonicalHash(replay)
		if err != nil {
			b.Fatal(err)
		}
		want, err := model.CanonicalHash(stored)
		if err != nil || got != want {
			b.Fatal("replay mismatch", err)
		}
	}
}
