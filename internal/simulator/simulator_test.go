package simulator_test

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
)

func rate(v float64) *float64 { return &v }

func fixture(t *testing.T) (*model.ClusterSnapshot, model.SimulationInput) {
	t.Helper()
	now := time.Unix(1700000000, 0).UTC()
	quality := model.DataQuality{Source: "fixture", Complete: true, ObservedAt: now, StaleAfter: now.Add(time.Minute), MappingVersion: model.StateMappingV1}
	s := &model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "cluster", ConfigVersion: "1", Capabilities: model.CapabilitySet{ConfigVersion: "1", ChainVersionCapture: true}, Quality: quality, ObservedAt: now, CreatedAt: now}
	p := model.DefaultPolicy(s.ClusterID)
	for _, id := range []string{"a", "b", "c", "d", "e", "f"} {
		s.Nodes = append(s.Nodes, model.ServiceNode{ID: id, ConfigVersion: "1", Status: "HEARTBEAT_CONNECTED", Rack: "r" + id, NetworkDomain: "x" + id, Quality: quality})
		s.Targets = append(s.Targets, model.Target{ID: id, NodeID: id, PhysicalDevice: "disk" + id, State: model.Serving, RawPublicState: "SERVING", Quality: quality})
		s.Metrics = append(s.Metrics, model.TargetMetrics{TargetID: id, WindowStart: now.Add(-p.BaselineWindow), WindowEnd: now, Aggregation: "mean", SchemaVersion: "1", Quality: quality, ReadBPS: rate(20), WriteBPS: rate(10), SafeReadBPS: rate(100), SafeWriteBPS: rate(100), BackgroundRead: rate(0), BackgroundWrite: rate(0)})
	}
	for i, ids := range [][]string{{"a", "b", "c"}, {"d", "e", "f"}} {
		s.Chains = append(s.Chains, model.Chain{ID: fmt.Sprint(i), Version: "1", OrderedTargetIDs: ids, Quality: quality})
	}
	s.ChainTables = []model.ChainTable{{ID: "t", Version: "1", ChainIDs: []string{"0", "1"}, Quality: quality}}
	for _, path := range []string{"ManagementPath", "ObservabilityPath", "DataPath", "MetadataPath"} {
		s.Paths = append(s.Paths, model.PathHealth{Path: path, State: "Healthy", ObservedAt: now, Quality: quality})
	}
	hash, err := model.CanonicalHash(p)
	if err != nil {
		t.Fatal(err)
	}
	snapHash, err := model.CanonicalHash(s)
	if err != nil {
		t.Fatal(err)
	}
	return s, model.SimulationInput{Policy: p, PolicyHash: hash, SnapshotHash: snapHash, SimulatorVersion: simulator.Version, ChainConfigVersion: s.ConfigVersion}
}

func simulate(t *testing.T, s *model.ClusterSnapshot, in model.SimulationInput) model.AnalysisBundle {
	t.Helper()
	before, err := model.CanonicalHash(s)
	if err != nil {
		t.Fatal(err)
	}
	a, err := (simulator.Simulator{}).Simulate(t.Context(), s, in)
	if err != nil {
		t.Fatal(err)
	}
	b, err := (simulator.Simulator{}).Simulate(t.Context(), s, in)
	if err != nil || !reflect.DeepEqual(a, b) {
		t.Fatalf("unstable replay %v", err)
	}
	after, err := model.CanonicalHash(s)
	if err != nil || before != after {
		t.Fatal("snapshot changed")
	}
	return a
}

func TestMaintenanceScenarios(t *testing.T) {
	middle := model.Action{Type: model.FailNode, ResourceID: "b"}
	set := func(state model.ServingState) model.Action {
		return model.Action{Type: model.SetTargetState, TargetID: "b", State: state}
	}
	for _, test := range []struct {
		name   string
		action model.Action
		modify func(*model.ClusterSnapshot)
		safe   bool
	}{
		{"node", middle, nil, true},
		{"maintenance", model.Action{Type: model.EvaluateMaintenance, ResourceID: "b"}, nil, true},
		{"ssd", model.Action{Type: model.FailSSD, ResourceID: "diskb"}, nil, true},
		{"rack", model.Action{Type: model.FailRack, ResourceID: "rb"}, nil, true},
		{"network", model.Action{Type: model.FailNetworkDomain, ResourceID: "xb"}, nil, true},
		{"offline", set(model.Offline), nil, true},
		{"syncing lacks budget", set(model.Syncing), nil, false},
		{"unknown state", set(model.Unknown), nil, false},
		{"head", model.Action{Type: model.FailNode, ResourceID: "a"}, nil, false},
		{"tail", model.Action{Type: model.FailNode, ResourceID: "c"}, nil, false},
		{"shared rack", model.Action{Type: model.FailRack, ResourceID: "rb"}, func(s *model.ClusterSnapshot) { s.Nodes[0].Rack = "rb" }, false},
		{"incomplete", middle, func(s *model.ClusterSnapshot) { s.Quality.Complete = false }, false},
		{"missing data", middle, func(s *model.ClusterSnapshot) { s.MissingData = []model.MissingData{{Source: "hardware"}} }, false},
		{"version changed", middle, func(s *model.ClusterSnapshot) { s.ConfigChangedDuringCapture = true }, false},
		{"missing table", middle, func(s *model.ClusterSnapshot) { s.ChainTables = nil }, false},
		{"stale", middle, func(s *model.ClusterSnapshot) { s.ObservedAt = s.CreatedAt.Add(-2 * time.Minute) }, false},
		{"degraded path", middle, func(s *model.ClusterSnapshot) { s.Paths[1].State = "Degraded" }, false},
		{"unknown health", middle, func(s *model.ClusterSnapshot) { s.Paths[0].State = "Unknown" }, false},
		{"missing path", middle, func(s *model.ClusterSnapshot) { s.Paths = s.Paths[1:] }, false},
		{"no metrics", middle, func(s *model.ClusterSnapshot) { s.Metrics = nil }, false},
		{"missing failed read", middle, func(s *model.ClusterSnapshot) { s.Metrics[1].ReadBPS = nil }, false},
		{"missing survivor write", middle, func(s *model.ClusterSnapshot) { s.Metrics[0].WriteBPS = nil }, false},
		{"missing read capacity", middle, func(s *model.ClusterSnapshot) { s.Metrics[0].SafeReadBPS = nil }, false},
		{"missing write capacity", middle, func(s *model.ClusterSnapshot) { s.Metrics[0].SafeWriteBPS = nil }, false},
		{"write hotspot", middle, func(s *model.ClusterSnapshot) { s.Metrics[0].WriteBPS = rate(81) }, false},
		{"read hotspot", middle, func(s *model.ClusterSnapshot) { s.Metrics[1].ReadBPS = rate(130) }, false},
		{"window mismatch", middle, func(s *model.ClusterSnapshot) { s.Metrics[1].WindowStart = s.Metrics[1].WindowStart.Add(time.Second) }, false},
		{"schema mismatch", middle, func(s *model.ClusterSnapshot) { s.Metrics[0].SchemaVersion = "2" }, false},
		{"aggregation mismatch", middle, func(s *model.ClusterSnapshot) { s.Metrics[0].Aggregation = "sum" }, false},
		{"zero read fallback", middle, func(s *model.ClusterSnapshot) { s.Metrics[0].ReadBPS = rate(0); s.Metrics[2].ReadBPS = rate(0) }, true},
		{"invalidated metric quality", middle, func(s *model.ClusterSnapshot) { s.Metrics[0].Quality.Complete = false }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			s, in := fixture(t)
			if test.modify != nil {
				test.modify(s)
			}
			in.Actions = []model.Action{test.action}
			result := simulate(t, s, in)
			if result.FeasibleByModel != test.safe || result.Candidate.Blast == nil || len(result.Candidate.Blast.AffectedChainIDs) != 1 || result.ChunkLevelVerified {
				t.Fatalf("expected safe=%v and affected chain, got safe=%v limitations=%v", test.safe, result.FeasibleByModel, result.Limitations)
			}
			if test.name == "zero read fallback" {
				m := result.Candidate.Redirection.Models[0]
				if len(m.Limitations) == 0 || m.Loads[0].ProjectedReadBPS.Upper != 10 {
					t.Fatalf("fallback: %+v", m)
				}
			}
		})
	}
}

func TestComposite(t *testing.T) {
	s, in := fixture(t)
	in.Actions = []model.Action{{Type: model.FailNode, ResourceID: "b"}, {Type: model.FailRack, ResourceID: "rb"}, {Type: model.SetTargetState, TargetID: "e", State: model.Offline}}
	a := simulate(t, s, in)
	if !reflect.DeepEqual(a.Candidate.Blast.FailedTargetIDs, []string{"b", "e"}) || !a.FeasibleByModel {
		t.Fatalf("composite blast %+v", a.Candidate.Blast)
	}
	in.Actions = append(in.Actions, model.Action{Type: model.SetTargetState, TargetID: "b", State: model.Serving})
	a = simulate(t, s, in)
	if !reflect.DeepEqual(a.Candidate.Blast.FailedTargetIDs, []string{"e"}) {
		t.Fatal(a.Candidate.Blast)
	}
}

func TestInvalidInputs(t *testing.T) {
	for _, action := range []model.Action{
		{Type: model.SetTargetState, TargetID: "b", State: "invalid"},
		{Type: model.FailNode, ResourceID: "b", TargetID: "c"},
		{Type: model.AddRecoveryLoad},
		{Type: model.EvaluateChainCandidate, CandidateChains: []model.Chain{{ID: "0", Version: "2", OrderedTargetIDs: []string{"a", "b", "c"}}}},
	} {
		s, in := fixture(t)
		in.Actions = []model.Action{action}
		if _, err := (simulator.Simulator{}).Simulate(t.Context(), s, in); err == nil {
			t.Errorf("accepted %+v", action)
		}
	}
	s, in := fixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (simulator.Simulator{}).Simulate(ctx, s, in); err == nil {
		t.Error("ignored cancellation")
	}
	s.Metrics[0].BackgroundRead = rate(math.NaN())
	if err := s.Validate(); err == nil {
		t.Error("accepted NaN")
	}
}
