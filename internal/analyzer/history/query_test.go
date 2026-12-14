package history_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/history"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func observed(second int64, read float64) *model.ClusterSnapshot {
	at := time.Unix(1700000000+second, 0).UTC()
	q := model.DataQuality{MappingVersion: model.StateMappingV1, ObservedAt: at, StaleAfter: at.Add(time.Minute), Complete: true}
	s := &model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "lab", CreatedAt: at, ObservedAt: at, ConfigVersion: "1", Quality: q, Capabilities: model.CapabilitySet{ConfigVersion: "1", ChainVersionCapture: true},
		Chains:      []model.Chain{{ID: "c", Version: "1", OrderedTargetIDs: []string{"a", "b", "c"}, Quality: q}},
		ChainTables: []model.ChainTable{{ID: "table", Version: "1", ChainIDs: []string{"c"}, Quality: q}}}
	for _, id := range []string{"a", "b", "c"} {
		s.Nodes = append(s.Nodes, model.ServiceNode{ID: id, Rack: id, Status: "HEARTBEAT_CONNECTED", ConfigVersion: "1", Quality: q})
		s.Targets = append(s.Targets, model.Target{ID: id, NodeID: id, PhysicalDevice: id, State: model.Serving, RawPublicState: "SERVING", Quality: q})
		zero, capacity := 0., 100.
		s.Metrics = append(s.Metrics, model.TargetMetrics{TargetID: id, WindowStart: at.Add(-30 * time.Minute), WindowEnd: at, SchemaVersion: "1", Aggregation: "mean", ReadBPS: &read, WriteBPS: &zero, SafeReadBPS: &capacity, SafeWriteBPS: &capacity, BackgroundRead: &zero, BackgroundWrite: &zero, Quality: q})
	}
	for _, id := range []string{"w3", "w1", "w2"} {
		s.Workloads = append(s.Workloads, model.WorkloadRecord{ID: id, Kind: "Checkpoint", WindowStart: at.Add(-time.Minute), WindowEnd: at, Quality: q, MappingTrusted: id != "w3", ChainTableID: "table", SLOBreached: model.ObservedSLO(id != "w2")})
	}
	return s
}

func query(t *testing.T, opts history.Options, inputs ...*model.ClusterSnapshot) []history.Observation {
	t.Helper()
	p := model.DefaultPolicy("lab")
	out, err := history.Query(t.Context(), p, opts, len(inputs), func(_ context.Context, i int) (*graph.Graph, string, error) {
		s := inputs[i]
		g, err := graph.Build(s)
		if err != nil {
			return nil, "", err
		}
		hash, err := model.CanonicalHash(s)
		return g, hash, err
	})
	want, hashErr := model.CanonicalHash(p)
	if err != nil || hashErr != nil || out.PolicyHash != want || out.ClusterID != "lab" || !out.Recomputed || len(out.Frames) != len(inputs) {
		t.Fatal(err, out)
	}
	return out.Frames
}

func TestExposureDoesNotImplyBreachOrCause(t *testing.T) {
	s := observed(0, 95)
	opts := history.Options{NodeID: "a", Limit: 1}
	first := query(t, opts, s)[0]
	if !first.Complete || first.UnknownMappings != 1 || first.AffectedWorkloads != 2 || first.WorkloadTotal != 3 || first.NextOffset != 1 || len(first.Workloads) != 1 {
		t.Fatal(first)
	}
	w := first.Workloads[0]
	if w.ID != "w1" || w.Mapping != "Trusted" || w.TableVersion != "1" || w.CoOccurrence != "Observed" || w.Exposure != "Exposed" || w.AffectedChains == nil || *w.AffectedChains != 1 || w.Causality != "Unknown" {
		t.Fatal(w)
	}
	opts.Offset = 1
	opts.AffectedOnly = true
	next := query(t, opts, s)[0]
	w = next.Workloads[0]
	if next.NextOffset != 0 || next.WorkloadTotal != 2 || w.ID != "w2" || w.SLOBreached == nil || *w.SLOBreached || w.CoOccurrence != "NoBreach" || w.Exposure != "Exposed" || w.Causality != "Unknown" {
		t.Fatal(next)
	}
	unknown := query(t, history.Options{WorkloadID: "w3", NodeID: "a"}, s)[0].Workloads[0]
	if unknown.Mapping != "MappingUnknown" || unknown.ChainTableID != "" || unknown.Exposure != "Unknown" || unknown.CoOccurrence != "Unknown" {
		t.Fatal(unknown)
	}
	missing := query(t, history.Options{NodeID: "missing", AffectedOnly: true}, s)[0]
	if missing.ExposureStatus != "NodeNotMapped" || missing.WorkloadStatus != "Partial" || missing.WorkloadTotal != 0 {
		t.Fatal(missing)
	}
}

func TestHistoryBindsStorageClusterIDIndependentlyOfCRName(t *testing.T) {
	p := model.DefaultPolicy("cr-name")
	load := func(_ context.Context, i int) (*graph.Graph, string, error) {
		s := observed(int64(i), 10)
		if i > 0 {
			s.ClusterID = "another"
		}
		g, err := graph.Build(s)
		if err != nil {
			return nil, "", err
		}
		hash, err := model.CanonicalHash(s)
		return g, hash, err
	}
	report, err := history.Query(t.Context(), p, history.Options{}, 1, load)
	if err != nil || report.ClusterID != "lab" {
		t.Fatal(report, err)
	}
	if _, err := history.Query(t.Context(), p, history.Options{}, 2, load); err == nil {
		t.Fatal("mixed cluster IDs accepted")
	}
}

func TestMappingNeedsOneVersionAndAnObservedWindow(t *testing.T) {
	for _, test := range []struct{ name, reason string }{
		{"versions", "AmbiguousTableVersion"}, {"noTable", "MissingTable"}, {"stale", "InvalidWorkloadWindow"}, {"future", "InvalidWorkloadWindow"}, {"outside", "MappingWindowMismatch"}, {"unconfirmed", "UnconfirmedPlacement"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := observed(0, 95)
			switch test.name {
			case "versions":
				second := s.ChainTables[0]
				second.Version = "2"
				s.ChainTables = append(s.ChainTables, second)
			case "noTable":
				s.Workloads[1].ChainTableID = "missing"
			case "stale":
				s.Workloads[1].Quality.StaleAfter = s.CreatedAt
			case "future":
				s.Workloads[1].WindowEnd = s.CreatedAt.Add(time.Second)
			case "outside":
				s.Workloads[1].WindowEnd = s.CreatedAt.Add(-time.Second)
			case "unconfirmed":
				s.ConfigChangedDuringCapture = true
			}
			w := query(t, history.Options{NodeID: "b", WorkloadID: "w1"}, s)[0].Workloads[0]
			if w.Mapping != "MappingUnknown" || w.Reason != test.reason || w.CoOccurrence != "Unknown" || w.Exposure != "Unknown" || w.AffectedChains != nil || w.Causality != "Unknown" {
				t.Fatal(w)
			}
		})
	}
}

func TestTrendRequiresAdjacentCompleteEvidence(t *testing.T) {
	a, b, c, d := observed(0, 90), observed(1, 10), observed(2, 15), observed(3, 19)
	b.Metrics[0].ReadBPS = nil
	frames := query(t, history.Options{}, a, b, c, d)
	if frames[0].CriticalFindings != 3 || frames[0].Delta != nil || frames[1].Complete || frames[1].PeakReadBPS != nil || frames[1].ResolvedFindings != 0 || frames[1].UnconfirmedFindings != 3 || frames[1].Delta != nil || frames[2].Delta != nil || frames[2].ResolvedFindings != 3 || frames[3].Delta == nil || frames[3].Delta.PeakReadBPS != 4 {
		t.Fatal(frames)
	}
	for _, name := range []string{"ConfigVersion", "Release", "ChainVersion", "PlacementOrTableVersion", "TrafficContract"} {
		s := observed(4, 22)
		switch name {
		case "ConfigVersion":
			s.ConfigVersion, s.Capabilities.ConfigVersion = "2", "2"
		case "Release":
			s.Capabilities.Release = "new"
		case "ChainVersion":
			s.Chains[0].Version = "2"
		case "PlacementOrTableVersion":
			s.ChainTables[0].Version = "2"
		case "TrafficContract":
			for i := range s.Metrics {
				s.Metrics[i].SchemaVersion = "2"
			}
		}
		last := query(t, history.Options{}, d, s)[1]
		if last.Delta != nil || !slices.Contains(last.VersionChanges, name) {
			t.Fatal(name, last)
		}
	}
}

func TestHistoryKeepsVersionBoundaryAcrossIncompleteObservations(t *testing.T) {
	a, b, c := observed(0, 90), observed(1, 10), observed(2, 10)
	b.Chains[0].Version, c.Chains[0].Version = "2", "2"
	b.Metrics[0].ReadBPS = nil
	frames := query(t, history.Options{}, a, b, c)
	if frames[1].UnconfirmedFindings != 3 || frames[2].ResolvedFindings != 0 || frames[2].Delta != nil {
		t.Fatal(frames)
	}
	a, b = observed(0, 90), observed(1, 10)
	b.Metrics[0].QueryID = "new-query"
	if next := query(t, history.Options{}, a, b)[1]; next.Delta != nil || !slices.Contains(next.VersionChanges, "TrafficContract") {
		t.Fatal(next)
	}
}

func TestHistoryRejectsOversizedInputs(t *testing.T) {
	for _, name := range []string{"identifier", "workloads", "expansion"} {
		t.Run(name, func(t *testing.T) {
			s := observed(0, 90)
			switch name {
			case "identifier":
				s.Workloads[0].ID = strings.Repeat("x", 513)
			case "expansion":
				for i := 1; i < 100; i++ {
					c := s.Chains[0]
					c.ID = fmt.Sprintf("c-%d", i)
					s.Chains = append(s.Chains, c)
					s.ChainTables[0].ChainIDs = append(s.ChainTables[0].ChainIDs, c.ID)
				}
				fallthrough
			case "workloads":
				bound := 50001
				if name == "expansion" {
					bound = 6667
				}
				for i := 0; i < bound; i++ {
					w := s.Workloads[1]
					w.ID = fmt.Sprintf("job-%d", i)
					s.Workloads = append(s.Workloads, w)
				}
			}
			g, err := graph.Build(s)
			if err != nil {
				t.Fatal(err)
			}
			h, err := model.CanonicalHash(s)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := history.Query(t.Context(), model.DefaultPolicy("lab"), history.Options{}, 1, func(context.Context, int) (*graph.Graph, string, error) { return g, h, nil }); err == nil {
				t.Fatal("oversized observation accepted")
			}
		})
	}
}

func TestRecoveryBoundsAndBudget(t *testing.T) {
	task := func(id string, n uint64) model.RecoveryTask {
		zero := 0.
		return model.RecoveryTask{ID: id, SourceTargetID: "a", DestinationTargetID: "b", PendingSyncBytes: &n, NetworkPathID: "path", NetworkProductionBPS: &zero, NetworkCapacityBPS: model.Estimate{Known: true, Lower: 100, Upper: 100, Method: "measured", Unit: "B/s", Confidence: "MetricEstimated"}}
	}
	a, b := observed(0, 10), observed(1, 10)
	a.Recoveries = []model.RecoveryTask{task("task", 100)}
	b.Recoveries = []model.RecoveryTask{task("task", 50)}
	frames := query(t, history.Options{}, a, b)
	if frames[0].MaxRecoverySeconds == nil || *frames[0].MaxRecoverySeconds != 2 || frames[1].Delta == nil || frames[1].Delta.RemainingBytes != "-50" {
		t.Fatal(frames)
	}
	b.Recoveries = []model.RecoveryTask{task("first", math.MaxUint64), task("second", 1)}
	if f := query(t, history.Options{}, b)[0]; f.Complete || f.RemainingBytes != nil || !slices.Contains(f.MissingReasons, "UnknownRemainingBytes") {
		t.Fatal(f)
	}
	b.Recoveries = []model.RecoveryTask{task("a", 1), task("b", 2), task("c", 3), task("d", 4), task("e", 5)}
	b.Targets[0].State = model.Offline
	if f := query(t, history.Options{}, b)[0]; f.Complete || f.AtRiskChains != 1 || f.MaxRecoverySeconds != nil || !slices.Contains(f.MissingReasons, "RecoveryBudgetExceeded") {
		t.Fatal(f)
	}
}

func TestHistoryRefusesInvalidRequestsAndPartialOutput(t *testing.T) {
	p := model.DefaultPolicy("lab")
	stop := errors.New("load failed")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		name  string
		opts  history.Options
		count int
	}{
		{"limit", history.Options{Limit: 101}, 1}, {"offset", history.Options{Offset: -1}, 1}, {"missing node", history.Options{AffectedOnly: true}, 1}, {"id", history.Options{NodeID: "x\n"}, 1}, {"too many", history.Options{}, 33}, {"cancel", history.Options{}, 2}, {"load", history.Options{}, 2}, {"duplicate", history.Options{}, 2}, {"cross-cluster", history.Options{ClusterID: "lab"}, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := t.Context()
			if test.name == "cancel" {
				c = ctx
			}
			out, err := history.Query(c, p, test.opts, test.count, func(_ context.Context, i int) (*graph.Graph, string, error) {
				if test.name == "load" && i == 1 {
					return nil, "", stop
				}
				s := observed(0, 1)
				if test.name == "cross-cluster" {
					s.ClusterID = "wrong"
				}
				if test.name != "duplicate" && test.name != "cross-cluster" && test.name != "load" {
					t.Fatal("unexpected load")
				}
				g, err := graph.Build(s)
				if err != nil {
					return nil, "", err
				}
				hash, err := model.CanonicalHash(s)
				return g, hash, err
			})
			if err == nil || len(out.Frames) > 0 || test.name == "load" && !errors.Is(err, stop) || test.name == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal(out, err)
			}
		})
	}
}
