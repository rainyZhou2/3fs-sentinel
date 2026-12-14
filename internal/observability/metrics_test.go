package observability

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"testing"
	"time"
)

func TestAgeAndRisk(t *testing.T) {
	m := NewMetrics()
	at := time.Unix(1000, 0)
	m.Now = func() time.Time { return at }
	m.ObserveSnapshot(&model.ClusterSnapshot{ClusterID: "c", ObservedAt: at}, &model.AnalysisResult{Findings: []model.Finding{{ChainID: "x", Reason: "a"}, {ChainID: "x", Reason: "a"}}})
	at = at.Add(time.Minute)
	all, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"srf_snapshot_age_seconds": 60, "srf_chains_at_risk": 1}
	for _, f := range all {
		if v, ok := want[f.GetName()]; ok {
			if f.Metric[0].Gauge.GetValue() != v {
				t.Error(f.GetName(), f.Metric)
			}
			delete(want, f.GetName())
		}
	}
	if len(want) > 0 {
		t.Error(want)
	}
}
