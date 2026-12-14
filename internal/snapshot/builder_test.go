package snapshot

import (
	"context"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"testing"
	"time"
)

type source struct{ model.Fragment }

func (s source) Name() string { return s.Source }
func (s source) Capabilities(context.Context) (model.CapabilitySet, error) {
	return s.Fragment.Capabilities, nil
}
func (s source) Collect(context.Context, model.CollectInput) (model.Fragment, error) {
	return s.Fragment, nil
}
func TestAgeAndOwnership(t *testing.T) {
	now := time.Unix(20000, 0)
	a := source{model.Fragment{Source: "admin", Complete: true, ObservedAt: now.Add(-time.Hour), Capabilities: model.CapabilitySet{ConfigVersion: "1"}, Targets: []model.Target{{ID: "1", NodeID: "a", State: model.Serving}}}}
	h := source{model.Fragment{Source: "hardware", Complete: true, ObservedAt: now, Targets: []model.Target{{ID: "1", NodeID: "b", State: model.Offline, RawPublicState: "OFFLINE"}}}}
	for _, providers := range [][]provider.Provider{{a, h}, {h, a}} {
		s, err := (Builder{Providers: providers, Now: func() time.Time { return now }}).Build(t.Context(), "id")
		if err != nil {
			t.Fatal(err)
		}
		if s.Quality.Complete || !s.Stale(now) || s.Targets[0].NodeID != "a" || s.Targets[0].State != model.Serving {
			t.Errorf("stale or ambiguous input accepted %+v", s.Quality)
		}
	}
}
func TestCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (Builder{Providers: []provider.Provider{source{}}}).Build(ctx, "id"); err == nil {
		t.Fatal("published cancelled capture")
	}
}

func TestBudgetExpiresBeforeSnapshot(t *testing.T) {
	now := time.Unix(20000, 0)
	a := source{model.Fragment{Source: "admin", Complete: true, ObservedAt: now, Capabilities: model.CapabilitySet{ConfigVersion: "1"}, Targets: []model.Target{{ID: "1", NodeID: "a", State: model.Serving}}}}
	rate := 12.
	expiry := now.Add(time.Second)
	metric := model.TargetMetrics{TargetID: "1", WindowStart: now.Add(-time.Minute * 30), WindowEnd: now, ReadBPS: &rate, WriteBPS: &rate, SafeReadBPS: &rate, Quality: model.DataQuality{Complete: true, ObservedAt: now, StaleAfter: expiry}}
	tel := source{model.Fragment{Source: "telemetry", ObservedAt: now, Complete: true, Metrics: []model.TargetMetrics{metric}}}
	s, err := (Builder{Providers: []provider.Provider{a, tel}, Now: func() time.Time { return now }, MaxSnapshotAge: time.Minute}).Build(t.Context(), "x")
	if err != nil {
		t.Fatal(err)
	}
	if !s.Quality.Complete || s.Stale(now) || !s.Stale(expiry) {
		t.Fatalf("snapshot outlives budget or is incomplete: %+v %+v", s.Quality, s.MissingData)
	}
}
