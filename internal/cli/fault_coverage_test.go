package cli

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
)

func faultCapture(t *testing.T, at time.Time) *model.ClusterSnapshot {
	t.Helper()
	s := fieldSnapshot(t, at)
	s.Targets[1].State, s.Targets[1].RawPublicState = model.Offline, "OFFLINE"
	s.Quality.Complete = false
	for i := range s.Metrics {
		rate := 15.
		s.Metrics[i].ReadBPS = &rate
	}
	row := &s.Metrics[1]
	row.ReadBPS, row.WriteBPS, row.Quality.Complete = nil, nil, false
	s.Paths[3].State = "Degraded"
	for _, field := range []string{"read", "write"} {
		s.MissingData = append(s.MissingData, model.MissingData{Source: "clickhouse", Resource: "b", Field: field, Reason: model.MissingTagReason, ObservedAt: s.ObservedAt})
	}
	return s
}

func TestClosedDrillWithUnavailableNode(t *testing.T) {
	at := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	base := fieldSnapshot(t, at)
	post := faultCapture(t, at.Add(32*time.Minute))
	post.Nodes[1].Rack, post.Targets[1].PhysicalDevice = "", ""
	post.Paths = slices.DeleteFunc(post.Paths, func(p model.PathHealth) bool { return p.Path == "NVMe/b" || p.Path == "RDMA/portb" })
	post.Paths[2].State, post.Paths[2].Quality.Complete = "Unknown", false
	post.MissingData = append(post.MissingData, model.MissingData{Source: "telemetry", Resource: "b", Field: "nodeReport", Reason: model.NodeTimeout, ObservedAt: post.ObservedAt})
	during := syncSnapshot(fieldSnapshot(t, at.Add(35*time.Minute)))
	rejoin := fieldSnapshot(t, at.Add(70*time.Minute))
	testClosedDrill(t, base, post, during, rejoin)

	dir, hash := pinnedCapture(t, post)
	raw := runCLI(t, 10, "lab", "verify", "--input", dir, "--release", "e23f2af")
	if !strings.Contains(string(raw), "UnconfirmedTopology") {
		t.Fatal(string(raw))
	}
	p := model.DefaultPolicy(post.ClusterID)
	plan := &model.MaintenancePlan{SnapshotHash: hash, ClusterRef: post.ClusterID, PolicyRef: p.Name, Approval: model.Approval{Required: true}, ObservedAt: post.ObservedAt, ConfigVersion: post.ConfigVersion}
	if err := planner.ValidateBaseline(plan, post, p, hash, post.CreatedAt); err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Fatal("partial baseline can be recommended", err)
	}
}

func TestFaultCounterCoverage(t *testing.T) {
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	base := fieldSnapshot(t, at)
	baseline := writeLabSnapshot(t, base)
	post := faultCapture(t, at.Add(32*time.Minute))
	event := at.Add(20 * time.Second)
	p := model.DefaultPolicy(base.ClusterID)
	pre, err := graph.Build(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, legacy := range []bool{false, true} {
		s := post.Clone()
		if legacy {
			s.MissingData = []model.MissingData{{Source: "clickhouse", Resource: "b", Field: "read", Reason: "missing, reset, duplicate or insufficient counter coverage"}}
		}
		raw := runCLI(t, 0, "lab", "compare", "Node", "b", "--input", baseline, "--observed", writeLabSnapshot(t, s), "--event-at", event.Format(time.RFC3339Nano))
		var out struct{ Comparison calibration.Comparison }
		if err := json.Unmarshal(raw, &out); err != nil || len(out.Comparison.Models) != 2 || len(out.Comparison.Limitations) > 0 {
			t.Fatal(err, string(raw))
		}
		for _, score := range out.Comparison.Models {
			if score.Compared != 2 || score.MAE == nil || *score.MAE != 0 {
				t.Fatal(score)
			}
		}
	}
	for name, change := range map[string]func(*model.ClusterSnapshot){
		"unknown target": func(s *model.ClusterSnapshot) {
			s.Targets[1].State, s.Targets[1].RawPublicState = model.Unknown, "UNKNOWN"
		},
		"unconfirmed failure": func(s *model.ClusterSnapshot) {
			s.Targets[1].State, s.Targets[1].RawPublicState = model.Serving, "SERVING"
		},
		"extra failure": func(s *model.ClusterSnapshot) {
			s.Targets[2].State, s.Targets[2].RawPublicState = model.Offline, "OFFLINE"
		},
		"surviving counter": func(s *model.ClusterSnapshot) { s.Metrics[0].WriteBPS = nil },
		"surviving budget":  func(s *model.ClusterSnapshot) { s.Metrics[2].SafeWriteBPS = nil },
		"surviving gap":     func(s *model.ClusterSnapshot) { s.MissingData[0].Resource = "a" },
		"expired budget":    func(s *model.ClusterSnapshot) { s.Metrics[0].Quality.StaleAfter = s.CreatedAt },
		"misaligned window": func(s *model.ClusterSnapshot) { s.Metrics[2].WindowEnd = s.ObservedAt.Add(-time.Second) },
		"failed window":     func(s *model.ClusterSnapshot) { s.Metrics[1].WindowStart = event.Add(-time.Second) },
		"disk change":       func(s *model.ClusterSnapshot) { *s.Targets[1].DiskIndex = 2 },
		"placement change":  func(s *model.ClusterSnapshot) { s.Targets[1].PhysicalDevice = "changed" },
		"flag only":         func(s *model.ClusterSnapshot) { s.MissingData = nil },
		"reset":             func(s *model.ClusterSnapshot) { s.MissingData[0].Reason = "counter reset" },
		"mixed reason with timestamp": func(s *model.ClusterSnapshot) {
			s.MissingData[0].Reason = "missing, reset, duplicate or insufficient counter coverage"
		},
		"wrong window identity": func(s *model.ClusterSnapshot) { s.MissingData[1].ObservedAt = event },
		"missing provider": func(s *model.ClusterSnapshot) {
			s.MissingData = append(s.MissingData, model.MissingData{Source: "telemetry", Resource: "b", Field: "collect"})
		},
		"unverified authority": func(s *model.ClusterSnapshot) { s.Targets[1].Quality.Source = "telemetry" },
		"bound unavailable node has survivor": func(s *model.ClusterSnapshot) {
			s.MissingData = append(s.MissingData, model.MissingData{Source: "telemetry", Resource: "a", Field: "nodeReport", Reason: model.NodeTimeout, ObservedAt: s.CreatedAt})
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := post.Clone()
			change(s)
			after, err := graph.Build(s)
			if err != nil {
				t.Fatal(err)
			}
			out, err := calibration.Compare(t.Context(), pre, after, p, "Node", "b", event)
			if err != nil || len(out.Limitations) == 0 || len(out.Models) != 2 {
				t.Fatal(err, out)
			}
			for _, score := range out.Models {
				if score.Compared != 0 || score.MAE != nil {
					t.Fatal(score)
				}
			}
		})
	}
}
