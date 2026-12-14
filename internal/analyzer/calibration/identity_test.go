package calibration

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestQualityIdentity(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()
	s := &model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "east", ConfigVersion: "1", CreatedAt: at, ObservedAt: at}
	for _, id := range []string{"a", "b"} {
		s.Nodes = append(s.Nodes, model.ServiceNode{ID: id, Rack: id, NetworkDomain: "fabric1", Tags: []string{"y", "x"}})
		s.Targets = append(s.Targets, model.Target{ID: id, NodeID: id, DiskIndex: new(int64), PhysicalDevice: "disk" + id, State: model.Serving, Quality: model.DataQuality{MappingVersion: model.StateMappingV1}})
		s.Metrics = append(s.Metrics, model.TargetMetrics{TargetID: id, QueryID: "io", Aggregation: "mean", SchemaVersion: "1", WindowStart: at.Add(-time.Minute), WindowEnd: at, ReadBPS: new(1.), Quality: model.DataQuality{Source: "clickhouse"}})
	}
	s.FailureDomains = []model.FailureDomain{{ID: "power", Type: "pdu", NodeIDs: []string{"b", "a"}, NetworkPaths: []string{"f1", "f2"}}}
	build := func(s *model.ClusterSnapshot) *graph.Graph {
		t.Helper()
		g, err := graph.Build(s)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	base := build(s)
	bind := func(before, post *graph.Graph) Trial {
		t.Helper()
		var v Trial
		if err := v.BindQuality(t.Context(), before, post); err != nil {
			t.Fatal(err)
		}
		if !model.ValidTopologyFingerprint(v.PlacementHash) || !model.ValidTopologyFingerprint(v.MeasurementHash) {
			t.Fatal(v)
		}
		return v
	}
	original := bind(base, base)
	changed := s.Clone()
	slices.Reverse(changed.Nodes)
	slices.Reverse(changed.Targets)
	slices.Reverse(changed.Metrics)
	slices.Reverse(changed.Nodes[0].Tags)
	slices.Reverse(changed.FailureDomains[0].NodeIDs)
	slices.Reverse(changed.FailureDomains[0].NetworkPaths)
	changed.Nodes[0].PID = 88
	changed.Targets[0].State = model.Offline
	changed.Metrics[0].WindowStart = at
	changed.Metrics[0].WindowEnd = at.Add(time.Minute)
	changed.Metrics[0].ReadBPS = new(42.)
	other := build(changed)
	if got := bind(other, other); got.PlacementHash != original.PlacementHash || got.MeasurementHash != original.MeasurementHash {
		t.Fatal("volatile fields or order changed the series")
	}
	for name, mutate := range map[string]func(*model.ClusterSnapshot){
		"rack":    func(s *model.ClusterSnapshot) { s.Nodes[0].Rack = "other" },
		"network": func(s *model.ClusterSnapshot) { s.Nodes[0].NetworkDomain = "fabric2" },
		"device":  func(s *model.ClusterSnapshot) { s.Targets[0].PhysicalDevice = "new-disk" },
		"slot":    func(s *model.ClusterSnapshot) { s.Targets[0].DiskIndex = new(int64(3)) },
		"domain":  func(s *model.ClusterSnapshot) { s.FailureDomains[0].NetworkPaths[0] = "f3" },
	} {
		t.Run(name, func(t *testing.T) {
			next := s.Clone()
			mutate(next)
			v := bind(build(next), base)
			if v.PlacementHash == original.PlacementHash || v.MeasurementHash != original.MeasurementHash {
				t.Fatal("unexpected placement identity", v)
			}
		})
	}
	for name, mutate := range map[string]func(*model.TargetMetrics){
		"query":       func(m *model.TargetMetrics) { m.QueryID = "other" },
		"source":      func(m *model.TargetMetrics) { m.Quality.Source = "telemetry" },
		"schema":      func(m *model.TargetMetrics) { m.SchemaVersion = "2" },
		"aggregation": func(m *model.TargetMetrics) { m.Aggregation = "sum" },
		"window":      func(m *model.TargetMetrics) { m.WindowStart = m.WindowStart.Add(time.Second) },
		"instance":    func(m *model.TargetMetrics) { m.Quality.RawReference = "sha256:" + strings.Repeat("b", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			next := s.Clone()
			mutate(&next.Metrics[0])
			g := build(next)
			before, after := bind(g, base), bind(base, g)
			if before.MeasurementHash == original.MeasurementHash || after.MeasurementHash == original.MeasurementHash || before.MeasurementHash == after.MeasurementHash {
				t.Fatal("contract identity missing from forecast or outcome")
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var trial Trial
	if err := trial.BindQuality(ctx, base, base); !errors.Is(err, context.Canceled) || trial.MeasurementHash != "" || trial.PlacementHash != "" {
		t.Fatal(err, trial)
	}
}

func TestQualityLegacySeriesHasNoDeltas(t *testing.T) {
	first := Trial{Topology: "sha256:" + strings.Repeat("1", 64), Config: "1", EventAt: time.Unix(1, 0), Comparison: Comparison{Models: []ModelError{{Model: "uniform", Compared: 2, Predicted: 2, MAE: new(1.)}}}}
	second := first
	second.EventAt = time.Unix(2, 0)
	r := Report{Trials: []Trial{first, second}}
	r.Summarize()
	if len(r.Quality) != 1 || r.Quality[0].Unscored != 2 || len(r.Quality[0].Events) != 2 {
		t.Fatal(r.Quality)
	}
	for _, event := range r.Quality[0].Events {
		if event.Change != nil || !slices.Contains(event.Limitations, "UnknownPhysicalPlacement") || !slices.Contains(event.Limitations, "UnknownMeasurementContract") {
			t.Fatal(event)
		}
	}
}
