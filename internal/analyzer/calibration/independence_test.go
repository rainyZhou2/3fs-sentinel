package calibration

import (
	"slices"
	"testing"
	"time"
)

func TestIndependenceAcrossGroupsAndRejoinBoundary(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	event := func(id string, start time.Time, targets ...string) Trial {
		s := &observations{start: start, end: start.Add(time.Minute), rejoined: start.Add(2 * time.Minute), targets: map[string]bool{}}
		for _, target := range targets {
			s.targets[target] = true
		}
		return Trial{ID: id, Resource: id, Workload: id, EventAt: start, sample: s, PrecommitVerified: true, Recovery: &RecoveryScore{Tasks: 1, Compared: 1, Intervals: 1, Within: 1}}
	}
	first := event("first", at, "b", "c")
	overlap := event("rack", at.Add(time.Second), "a", "c")
	disjoint := event("disjoint", at.Add(2*time.Second), "z")
	adjacent := event("adjacent", at.Add(time.Minute), "b")
	equal := event("equal", first.sample.rejoined, "c")
	later := event("later", first.sample.rejoined.Add(time.Nanosecond), "b")
	r := Report{EvidenceVersion: "v3", Trials: []Trial{equal, later, overlap, disjoint, adjacent, first}}
	for range 2 {
		r.Summarize()
		if r.Passed || r.AcceptancePassed || !r.PrecommitVerified || r.Independence.IndependentTrials != 3 || r.Independence.ExcludedTrials != 3 || len(r.Groups) != 3 || len(r.RawGroups) != 6 {
			t.Fatal(r)
		}
		for _, v := range r.Trials {
			var want []string
			switch v.ID {
			case "equal", "adjacent":
				want = []string{"OverlappingFaultEvents"}
			case "rack":
				want = []string{"OverlappingCounterWindows", "OverlappingFaultEvents"}
			default:
				if v.Exclusion != nil {
					t.Fatal(v)
				}
				continue
			}
			if v.Exclusion == nil || v.Exclusion.ConflictsWith != first.ID || !slices.Equal(v.Exclusion.Reasons, want) {
				t.Fatal(v)
			}
		}
		slices.Reverse(r.Trials)
	}
}

func TestUnboundV3CannotInheritAcceptance(t *testing.T) {
	read, threshold, limit := 0., 1., int64(1)
	trial := Trial{PrecommitVerified: true, Recovery: &RecoveryScore{Tasks: 1, Compared: 1, Within: 1, Intervals: 1}, Comparison: Comparison{Models: []ModelError{{Model: "uniform", Predicted: 1, Compared: 1, MAE: &read}}}}
	r := Report{EvidenceVersion: "v3", MinHitRate: &threshold, PointToleranceNanos: &limit, Trials: []Trial{trial}, AcceptancePassed: true, Passed: true}
	r.Summarize()
	if r.Passed || r.AcceptancePassed || !r.PrecommitVerified || r.Independence.ExcludedTrials != 1 || len(r.Groups) != 0 || len(r.RawGroups) != 1 || *r.RawGroups[0].HitRate != 1 || !slices.Equal(r.Trials[0].Exclusion.Reasons, []string{"MissingIndependenceEvidence"}) {
		t.Fatal(r)
	}
	r.EvidenceVersion = "v2"
	r.Summarize()
	if !r.Passed || r.AcceptancePassed || r.Independence != nil || len(r.RawGroups) != 0 || len(r.Groups) != 1 || r.Trials[0].Exclusion != nil {
		t.Fatal(r)
	}
}
