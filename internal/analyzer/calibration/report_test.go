package calibration

import (
	"fmt"
	"math"
	"testing"
	"time"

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
	r.Trials[0].Recovery = &RecoveryScore{Tasks: 1, Compared: 1, Intervals: 1, Within: 1}
	r.Summarize()
	if r.Passed {
		t.Fatal("one recovery trace silently covered two drills")
	}
	r.Trials[1].Recovery = &RecoveryScore{Tasks: 2, Compared: 2, Intervals: 2, Within: 2}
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

func TestRecoveryPointsAndIntervalsHaveSeparateDenominators(t *testing.T) {
	estimate := func(id string, lower, upper float64) model.RecoveryResult {
		return model.RecoveryResult{TaskID: id, RecoverySeconds: model.Estimate{Known: true, Lower: lower, Upper: upper, Unit: "s", Method: "measured budgets", Confidence: "MetricEstimated"}}
	}
	unbound := estimate("unbound", 1, 3)
	unbound.RecoverySeconds.Method = ""
	values := []model.RecoveryResult{estimate("point", 2, 2), estimate("range", 1, 3), estimate("late", 2, 2), estimate("missing", 1, 2), unbound}
	tolerance := int64(1_000_000)
	score := ScoreRecovery(values, map[string]float64{"point": 2.001, "range": 3, "late": 4, "unbound": 2}, &tolerance)
	if score.Tasks != 5 || score.Compared != 3 || len(score.Unscored) != 2 || score.Intervals != 1 || score.Within != 1 || score.HitRate == nil || *score.HitRate != 1 {
		t.Fatal(score)
	}
	p := score.Points
	if p == nil || p.Samples != 2 || p.ToleranceRate == nil || *p.ToleranceRate != 0.5 || math.Abs(p.MAE-1.0005) > 1e-10 || math.Abs(p.Bias+1.0005) > 1e-10 || math.Abs(p.MeanAbsoluteRelativeError-(0.001/2.001+0.5)/2) > 1e-10 || math.Abs(p.P50-0.001) > 1e-10 || p.P95 != 2 {
		t.Fatal(p)
	}
	solo := ScoreRecovery(values[:1], map[string]float64{"point": 2.001}, nil)
	if solo.HitRate != nil || solo.Within != 0 || solo.Points == nil || solo.Points.ToleranceRate != nil {
		t.Fatal(solo)
	}
}

func TestRecoveryGroupAggregatesPerTaskAndSeparatesBlockedBacktests(t *testing.T) {
	threshold, limit := 1., int64(1_000_000)
	read := 0.
	trial := func(event int64, values ...float64) Trial {
		var estimates []model.RecoveryResult
		times := map[string]float64{}
		for i, actual := range values {
			id := fmt.Sprint(i)
			estimates = append(estimates, model.RecoveryResult{TaskID: id, RecoverySeconds: model.Estimate{Known: true, Lower: 2, Upper: 2, Unit: "s", Method: "measured", Confidence: "MetricEstimated"}})
			times[id] = actual
		}
		score := ScoreRecovery(estimates, times, &limit)
		at := time.Unix(event, 0)
		return Trial{ID: fmt.Sprint(event), EventAt: at, sample: &observations{targets: map[string]bool{"b": true}, start: at, end: at.Add(time.Second), rejoined: at.Add(time.Minute)}, PrecommitVerified: true, Recovery: &score, Comparison: Comparison{Models: []ModelError{{Model: "uniform", Compared: 1, Predicted: 1, MAE: &read}}}}
	}
	r := Report{EvidenceVersion: "v3", MinHitRate: &threshold, PointToleranceNanos: &limit, Trials: []Trial{trial(1, 2.001), trial(101, 2, 2, 2)}}
	r.Summarize()
	if !r.Passed || !r.AcceptancePassed || r.Groups[0].HitRate != nil || r.Groups[0].Points.Samples != 4 || math.Abs(r.Groups[0].Points.MAE-0.00025) > 1e-10 || r.Groups[0].Points.P50 != 0 {
		t.Fatal(r)
	}
	r.Trials[0] = trial(1, 1, 2)
	r.Summarize()
	if r.Passed || r.AcceptancePassed || *r.Groups[0].Points.ToleranceRate != 0.8 {
		t.Fatal(r)
	}
	r.BacktestOnly = true
	r.Trials[0].Blocked = true
	r.Summarize()
	if r.Passed || r.AcceptancePassed || len(r.Groups) != 2 || !r.Groups[0].Blocked || r.Groups[1].Blocked || r.Groups[0].Points.Samples != 2 || r.Groups[1].Points.Samples != 3 {
		t.Fatal(r)
	}
}
