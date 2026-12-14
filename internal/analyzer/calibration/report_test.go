package calibration

import (
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestWeightedReadAndRequiredRecoveryCoverage(t *testing.T) {
	makeTrial := func(group string, n int, err float64) Trial {
		return Trial{Kind: model.FailNode, Workload: group, Comparison: Comparison{Models: []ModelError{{Model: "uniform", Predicted: n, Compared: n, MAE: &err}}}}
	}
	a, b, c := makeTrial("A", 1, 10), makeTrial("A", 4, 0), makeTrial("B", 1, 0)
	r := Report{MaxReadMAE: 2, Trials: []Trial{a, b, c}}
	r.Summarize()
	if !r.Passed || len(r.Groups) != 2 || *r.Groups[0].Models[0].MAE != 2 || r.Groups[0].HitRate != nil {
		t.Fatal(r)
	}
	threshold := 0.9
	r.MinHitRate = &threshold
	r.Trials = r.Trials[:2]
	r.Trials[0].Recovery = &RecoveryScore{Tasks: 1, Compared: 1, Within: 1}
	r.Summarize()
	if r.Passed {
		t.Fatal("one recovery trace silently covered two drills")
	}
	r.Trials[1].Recovery = &RecoveryScore{Tasks: 2, Compared: 2, Within: 2}
	r.Summarize()
	if !r.Passed {
		t.Fatal(r)
	}
	r.Trials[0].Comparison.Limitations = []string{"drift"}
	r.Summarize()
	if r.Passed {
		t.Fatal("ignored incomplete trial")
	}
}
