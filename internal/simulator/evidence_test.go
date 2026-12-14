package simulator_test

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"strings"
	"testing"
	"time"
)

func TestSharedPositionReconciliation(t *testing.T) {
	for _, tc := range []string{"derived", "partial", "partial without total", "partial exceeds total", "inconsistent", "window", "scope capacity", "stale"} {
		t.Run(tc, func(t *testing.T) {
			s, in := fixture(t)
			s.Chains[1].OrderedTargetIDs[0] = "a"
			base := &s.Metrics[0]
			base.BackgroundRead = rate(3)
			m := *base
			m.ChainID = "0"
			m.ReadBPS, m.WriteBPS = rate(5), rate(2)
			m.SafeReadBPS, m.SafeWriteBPS, m.BackgroundRead, m.BackgroundWrite = nil, nil, nil, nil
			n := m
			n.ChainID = "1"
			n.ReadBPS, n.WriteBPS = rate(15), rate(8)
			switch tc {
			case "derived", "partial without total":
				base.ReadBPS, base.WriteBPS = nil, nil
			case "inconsistent":
				n.WriteBPS = rate(9)
			case "window":
				n.WindowStart = n.WindowStart.Add(time.Second)
			case "scope capacity":
				n.SafeReadBPS = rate(99)
			case "stale":
				n.Quality.ObservedAt = s.CreatedAt.Add(-time.Hour)
			case "partial exceeds total":
				m.ReadBPS = rate(21)
			}
			s.Metrics = append(s.Metrics, m)
			if tc != "partial" && tc != "partial without total" && tc != "partial exceeds total" {
				s.Metrics = append(s.Metrics, n)
			}
			in.Actions = []model.Action{{Type: model.FailNode, ResourceID: "b"}}
			a := simulate(t, s, in)
			valid := tc == "derived" || tc == "partial"
			if a.FeasibleByModel != valid {
				t.Fatalf("feasible=%v %v", a.FeasibleByModel, a.Limitations)
			}
			if tc == "inconsistent" && !strings.Contains(strings.Join(a.Limitations, " "), "chain totals disagree") {
				t.Errorf("lost reason: %v", a.Limitations)
			}
			load := a.Candidate.Redirection.Models[0].Loads[0]
			if valid && (!load.ProjectedReadBPS.Known || load.TargetID != "a" || load.ProjectedReadBPS.Upper != 27 || load.ProjectedWriteBPS.Upper != 10) {
				t.Fatalf("wrong production/redirect accounting %+v", load)
			}
		})
	}
}

func TestMeasuredRecovery(t *testing.T) {
	for _, tc := range []string{"ok", "stale", "window", "membership", "version", "state", "path conflict", "incomplete activity"} {
		t.Run(tc, func(t *testing.T) {
			s, in := fixture(t)
			s.Targets[1].State = model.Syncing
			s.Targets[1].RawPublicState = "SYNCING"
			task := recoveryTask("job", "a", "b", 50)
			e := &model.RecoveryEvidence{Source: "telemetry-progress-v1", ChainID: "0", ChainVersion: "1", ObservedAt: s.CreatedAt, WindowStart: s.Metrics[0].WindowStart, WindowEnd: s.Metrics[0].WindowEnd}
			e.TotalBytes, e.CompletedBytes = task.PendingSyncBytes, new(uint64)
			task.Evidence = e
			switch tc {
			case "stale":
				e.ObservedAt = e.ObservedAt.Add(-time.Hour)
				e.WindowStart, e.WindowEnd = e.WindowStart.Add(-time.Hour), e.WindowEnd.Add(-time.Hour)
			case "window":
				e.WindowStart = e.WindowStart.Add(time.Second)
			case "membership":
				task.SourceTargetID = "d"
			case "version":
				e.ChainVersion = "2"
			case "state":
				s.Targets[1].State = model.Serving
			case "path conflict":
				other := recoveryTask("other", "a", "c", 50)
				other.NetworkProductionBPS = rate(21)
				s.Recoveries = []model.RecoveryTask{other}
			case "incomplete activity":
				s.Targets[4].State = model.Syncing
			}
			s.Recoveries = append(s.Recoveries, task)
			a := simulate(t, s, in)
			if len(a.Candidate.Recovery) == 0 || a.Candidate.Recovery[0].RecoverySeconds.Known != (tc == "ok") {
				t.Fatalf("unexpected recovery estimate %+v", a.Candidate.Recovery)
			}
		})
	}
}
