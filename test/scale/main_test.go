package main

import (
	"testing"
)

func TestRun(t *testing.T) {
	root := t.TempDir()
	result, err := run(t.Context(), root, shape{Nodes: 8, Chains: 120, Workloads: 12}, 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result.Iterations != 2 || result.AffectedChains == 0 || result.ArtifactBytes == 0 || result.MetricSeries == 0 || result.ResultHash == "" || result.SimulationP95MS <= 0 || result.CaptureP95MS <= 0 {
		t.Fatalf("incomplete report %+v", result)
	}
}

func TestRejectInvalidShape(t *testing.T) {
	if _, err := run(t.Context(), t.TempDir(), shape{Nodes: 2, Chains: 4}, 1, 0); err == nil {
		t.Error("accepted undersized topology")
	}
}

func TestSoakGates(t *testing.T) {
	r := report{Iterations: 20, ElapsedSeconds: 86400, StartGoroutines: 3, EndGoroutines: 3, MaxRSSBytes: 100, CaptureP95MS: 60000, SimulationP95MS: 15000}
	if err := r.check(100, 0); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*report){
		func(v *report) { v.EndGoroutines++ },
		func(v *report) { v.MaxRSSBytes++ },
		func(v *report) { v.CaptureP95MS++ },
		func(v *report) { v.SimulationP95MS++ },
	} {
		b := r
		change(&b)
		if b.check(100, 0) == nil {
			t.Fatal("unreported budget breach")
		}
	}
}
