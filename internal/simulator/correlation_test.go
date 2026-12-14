package simulator_test

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"testing"
	"time"
)

func TestWorkloadMapping(t *testing.T) {
	s, in := fixture(t)
	s.Metrics[0].ReadBPS = rate(90)
	w := model.WorkloadRecord{ID: "training", Kind: "Checkpoint", MappingTrusted: true, ChainTableID: "t", WindowStart: s.CreatedAt.Add(-time.Minute), WindowEnd: s.CreatedAt, SLOBreached: model.SLOBreached, Quality: s.Quality}
	s.Workloads = []model.WorkloadRecord{w}
	a := simulate(t, s, in)
	if a.Baseline.Workload[0].Level != model.ContributingFactor || len(a.Baseline.Workload[0].FindingIDs) == 0 {
		t.Fatalf("missing observed link %+v", a.Baseline.Workload)
	}
	in.Actions = []model.Action{{Type: model.FailNode, ResourceID: "b"}}
	if b := simulate(t, s, in); b.Candidate.Workload[0].Level != model.Correlated {
		t.Fatal("hypothetical load promoted to observed cause")
	}
	for _, change := range []func(*model.WorkloadRecord){
		func(w *model.WorkloadRecord) { w.MappingTrusted = false }, func(w *model.WorkloadRecord) { w.Quality.Complete = false },
		func(w *model.WorkloadRecord) {
			w.WindowStart = w.WindowStart.Add(-time.Hour)
			w.WindowEnd = w.WindowEnd.Add(-time.Hour)
		},
		func(w *model.WorkloadRecord) { w.ChainTableID = "missing" },
	} {
		s.Workloads[0] = w
		change(&s.Workloads[0])
		if b := simulate(t, s, in); b.Baseline.Workload[0].Level != model.Observed {
			t.Error("untrusted link")
		}
	}
}

func TestDeclaredDomains(t *testing.T) {
	s, in := fixture(t)
	s.Nodes[1].Rack = ""
	s.FailureDomains = []model.FailureDomain{{Type: "rack", ID: "rb", DeviceIDs: []string{"diskb"}}}
	in.Actions = []model.Action{{Type: model.FailRack, ResourceID: "rb"}}
	if b := simulate(t, s, in); !b.FeasibleByModel || len(b.Candidate.Blast.FailedTargetIDs) != 1 {
		t.Error(b.Limitations)
	}
	s.FailureDomains = append(s.FailureDomains, model.FailureDomain{Type: "rack", ID: "ra", NodeIDs: []string{"b"}})
	if b := simulate(t, s, in); b.FeasibleByModel {
		t.Error("ambiguous placement passed")
	}
}

func TestSharedTargetAggregate(t *testing.T) {
	s, in := fixture(t)
	s.Chains[1].OrderedTargetIDs[0] = "a"
	s.Metrics[0].BackgroundRead = rate(5)
	for _, id := range []string{"0", "1"} {
		m := s.Metrics[0]
		m.ChainID = id
		m.ReadBPS = rate(10)
		m.WriteBPS = rate(5)
		m.SafeReadBPS, m.SafeWriteBPS, m.BackgroundRead, m.BackgroundWrite = nil, nil, nil, nil
		s.Metrics = append(s.Metrics, m)
	}
	in.Actions = []model.Action{{Type: model.FailNode, ResourceID: "b"}, {Type: model.FailNode, ResourceID: "e"}}
	a := simulate(t, s, in)
	load := a.Candidate.Redirection.Models[1].Loads[0]
	if load.ProjectedReadBPS.Upper != 45 || load.ProjectedWriteBPS.Upper != 10 {
		t.Fatalf("duplicate background or writes %+v", load)
	}
	s.Metrics[7].Aggregation = "sum"
	if b := simulate(t, s, in); b.FeasibleByModel {
		t.Error("misaligned shared target")
	}
}
