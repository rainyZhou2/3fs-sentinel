package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestInputFaults(t *testing.T) {
	b := snapshot.Builder{Providers: []provider.Provider{shape{8, 120, 12}}, Now: epoch}
	s, err := b.Build(t.Context(), "synthetic")
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "ordered")
	m, err := artifact.WriteSnapshot(dir, s)
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(s.Chains)
	slices.Reverse(s.Targets)
	slices.Reverse(s.Metrics)
	other, err := artifact.WriteSnapshot(filepath.Join(t.TempDir(), "reversed"), s)
	if err != nil || m.ContentHash != other.ContentHash {
		t.Fatalf("order changed artifact %v", err)
	}
	if err := os.Chmod(filepath.Join(dir, "chains.jsonl"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(dir, "chains.jsonl"), 10); err != nil {
		t.Fatal(err)
	}
	if _, _, err := artifact.ReadSnapshot(dir, artifact.DefaultLimits()); err == nil {
		t.Error("accepted truncated section")
	}
	bad := s.Clone()
	bad.Targets = append(bad.Targets, bad.Targets[0])
	if bad.Validate() == nil {
		t.Error("accepted duplicate target")
	}
	p := model.DefaultPolicy(s.ClusterID)
	hash, err := model.CanonicalHash(p)
	if err != nil {
		t.Fatal(err)
	}
	input := model.SimulationInput{SnapshotHash: m.ContentHash, ChainConfigVersion: "2", SimulatorVersion: simulator.Version, Policy: p, PolicyHash: hash}
	if _, err := (simulator.Simulator{}).Simulate(t.Context(), s, input); err == nil {
		t.Error("accepted changed version")
	}
}
