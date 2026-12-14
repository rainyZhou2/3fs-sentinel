package simulator_test

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"testing"
)

func recoveryTask(id, src, dst string, bytes uint64) model.RecoveryTask {
	return model.RecoveryTask{ID: id, SourceTargetID: src, DestinationTargetID: dst, NetworkPathID: "shared", NetworkCapacityBPS: model.Estimate{Known: true, Lower: 200, Upper: 200, Unit: "B/s", Method: "measured", Confidence: "MetricEstimated"}, NetworkProductionBPS: rate(20), PendingSyncBytes: &bytes}
}

func TestSharedRecovery(t *testing.T) {
	s, in := fixture(t)
	in.Actions = []model.Action{{Type: model.AddRecoveryLoad, RecoveryTasks: []model.RecoveryTask{recoveryTask("2", "a", "d", 150), recoveryTask("1", "a", "f", 50)}}}
	a := simulate(t, s, in)
	r := a.Candidate.Recovery
	if len(r) != 2 || r[0].TaskID != "1" || r[0].RecoverySeconds.Upper != 2 || r[1].RecoverySeconds.Upper != 4 || !a.FeasibleByModel {
		t.Fatalf("unexpected dynamic estimates %+v %v", r, a.Limitations)
	}
	in.Actions = append(in.Actions, model.Action{Type: model.FailNode, ResourceID: "b"})
	s.Metrics[1].ReadBPS = rate(80)
	a = simulate(t, s, in)
	if a.Candidate.Recovery[1].RecoverySeconds.Upper != 5 || a.FeasibleByModel {
		t.Fatalf("expected redirected read to reduce recovery budget %+v", a.Candidate.Recovery)
	}
}

func TestUnknownRecovery(t *testing.T) {
	for _, test := range []struct {
		name   string
		modify func(*model.ClusterSnapshot, *model.RecoveryTask)
	}{
		{"missing bytes", func(_ *model.ClusterSnapshot, task *model.RecoveryTask) { task.PendingSyncBytes = nil }},
		{"missing production", func(s *model.ClusterSnapshot, _ *model.RecoveryTask) { s.Metrics[0].ReadBPS = nil }},
		{"missing path usage", func(_ *model.ClusterSnapshot, task *model.RecoveryTask) { task.NetworkProductionBPS = nil }},
		{"mismatched window", func(s *model.ClusterSnapshot, _ *model.RecoveryTask) {
			s.Metrics[2].WindowStart = s.Metrics[2].WindowStart.Add(1)
		}},
		{"unavailable source", func(s *model.ClusterSnapshot, _ *model.RecoveryTask) { s.Targets[0].State = model.Offline }},
		{"missing network", func(_ *model.ClusterSnapshot, task *model.RecoveryTask) { task.NetworkCapacityBPS.Known = false }},
		{"exhausted network", func(_ *model.ClusterSnapshot, task *model.RecoveryTask) { task.NetworkProductionBPS = rate(250) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			s, in := fixture(t)
			task := recoveryTask("1", "a", "c", 50)
			test.modify(s, &task)
			s.Recoveries = []model.RecoveryTask{task}
			a := simulate(t, s, in)
			if a.FeasibleByModel || a.Candidate.Recovery[0].RecoverySeconds.Known || len(a.Candidate.Recovery[0].Limitations) == 0 {
				t.Fatalf("missing recovery evidence %+v", a.Candidate.Recovery)
			}
		})
	}
}

func TestNetworkFailureDisablesPathAcrossCombinedActions(t *testing.T) {
	s, in := fixture(t)
	s.FailureDomains = []model.FailureDomain{{Type: "networkDomain", ID: "xb", NodeIDs: []string{"b"}, NetworkPaths: []string{"shared"}}}
	add := model.Action{Type: model.AddRecoveryLoad, RecoveryTasks: []model.RecoveryTask{recoveryTask("1", "a", "c", 10)}}
	fail := model.Action{Type: model.FailNetworkDomain, ResourceID: "xb"}
	for _, actions := range [][]model.Action{{add, fail}, {fail, add}} {
		in.Actions = actions
		a := simulate(t, s, in)
		if a.FeasibleByModel || a.Candidate.Recovery[0].RecoverySeconds.Known {
			t.Fatalf("failed path retained capacity %+v", a.Candidate.Recovery)
		}
	}
}
