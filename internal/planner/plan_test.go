package planner

import (
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestApprovalPreconditions(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	for _, tc := range []string{"valid", "infeasible", "future observation", "future capture", "observe only", "approval outside policy", "unbound analysis", "versions unknown", "analysis cluster", "analysis time", "analysis action", "policy duration", "policy requires approval", "snapshot expiry", "invalid identity"} {
		t.Run(tc, func(t *testing.T) {
			p := model.DefaultPolicy("cluster")
			s := &model.ClusterSnapshot{ClusterID: "stage", ObservedAt: now, CreatedAt: now, ConfigVersion: "1", Quality: model.DataQuality{Complete: true, StaleAfter: now.Add(time.Minute)}, Capabilities: model.CapabilitySet{ChainVersionCapture: true, ConfigVersion: "1"}, Chains: []model.Chain{{ID: "1", Version: "2", Quality: model.DataQuality{Complete: true}}}}
			hash, err := model.CanonicalHash(p)
			if err != nil {
				t.Fatal(err)
			}
			action := model.Action{Type: model.FailNode, ResourceID: "node-1"}
			input := model.SimulationInput{SnapshotHash: "snapshot", ChainConfigVersion: "1", PolicyHash: hash, SimulatorVersion: "test", Policy: p, Actions: []model.Action{action}}
			result := model.AnalysisBundle{APIVersion: model.AnalysisAPIVersion, ClusterID: s.ClusterID, ObservedAt: now, SnapshotCreatedAt: now, SnapshotHash: "snapshot", ChainConfigVersion: "1", PolicyHash: hash, SimulatorVersion: "test", FeasibleByModel: true, Input: input}
			plan := &model.MaintenancePlan{Phase: "Simulated", SnapshotHash: "snapshot", ConfigVersion: "1", FeasibleByModel: true, ObservedAt: now, ClusterRef: p.ClusterRef, PolicyRef: p.Name, Action: action, Analysis: result, Approval: model.Approval{Required: true}}
			user := "operator"
			switch tc {
			case "infeasible":
				plan.FeasibleByModel = false
			case "future observation":
				s.ObservedAt = now.Add(time.Hour)
			case "future capture":
				s.CreatedAt = now.Add(time.Hour)
			case "observe only":
				p.Mode = "observe"
			case "approval outside policy":
				p.Guardrails.AllowedActions = []string{"EmitEvent"}
			case "versions unknown":
				s.Capabilities.ChainVersionCapture = false
			case "unbound analysis":
				plan.Analysis.SnapshotHash = ""
			case "analysis time":
				plan.Analysis.ObservedAt = now.Add(-time.Second)
			case "analysis cluster":
				plan.Analysis.ClusterID = "other"
			case "analysis action":
				plan.Analysis.Input.Actions[0].ResourceID = "other"
			case "policy duration":
				p.Guardrails.SnapshotMaxAge = time.Hour
			case "policy requires approval":
				plan.Approval.Required = false
			case "snapshot expiry":
				s.Quality.StaleAfter = now
			case "invalid identity":
				user = " "
			}
			err = ValidateApproval(plan, s, p, "snapshot", "analysis", user, now)
			if tc == "valid" {
				if err != nil || plan.Phase != "Approved" || !plan.ApprovedByHuman || plan.Approval.AnalysisHash != "analysis" {
					t.Fatalf("approval failed: %v", err)
				}
			} else if err == nil || plan.Phase != "Simulated" || plan.ApprovedByHuman {
				t.Fatal("unsafe approval accepted")
			}
		})
	}
}
func TestSupersedeDuringSimulation(t *testing.T) {
	p := &model.MaintenancePlan{Phase: "Simulating"}
	if err := Transition(p, "Superseded"); err != nil {
		t.Fatal(err)
	}
	if err := Transition(p, "Approved"); err == nil {
		t.Fatal("approved obsolete result")
	}
}

func TestChainVersionsHashIsStableAndBindsVersions(t *testing.T) {
	s := &model.ClusterSnapshot{Chains: []model.Chain{{ID: "b", Version: "2"}, {ID: "a", Version: "1"}}}
	hash := func() string {
		t.Helper()
		v, e := ChainVersionsHash(s)
		if e != nil {
			t.Fatal(e)
		}
		return v
	}
	first := hash()
	s.Chains[0], s.Chains[1] = s.Chains[1], s.Chains[0]
	if hash() != first {
		t.Fatal("depends on input order")
	}
	s.Chains[0].Version = "3"
	if hash() == first {
		t.Fatal("version change ignored")
	}
}

func TestEarliestEvidenceExpiry(t *testing.T) {
	now := time.Now().UTC()
	p := model.DefaultPolicy("c")
	s := &model.ClusterSnapshot{ObservedAt: now, Quality: model.DataQuality{StaleAfter: now.Add(time.Minute)}, Metrics: []model.TargetMetrics{{Quality: model.DataQuality{StaleAfter: now.Add(time.Second)}}}}
	if !ValidUntil(s, p).Equal(now.Add(time.Second)) {
		t.Fatal("target budget outlived")
	}
	s.Paths = []model.PathHealth{{Path: "ReadProbe", ObservedAt: now, Quality: model.DataQuality{StaleAfter: now}}}
	if !ValidUntil(s, p).Equal(now) {
		t.Fatal("expired probe ignored")
	}
}

func TestDecisionSamplesBoundTime(t *testing.T) {
	at := time.Unix(1800000000, 0)
	p := model.DefaultPolicy("cluster")
	q := model.DataQuality{Complete: true, ObservedAt: at, StaleAfter: at.Add(time.Hour)}
	s := &model.ClusterSnapshot{Quality: q, CreatedAt: at, ObservedAt: at, Nodes: []model.ServiceNode{{Quality: q}}, Targets: []model.Target{{Quality: q}}, Chains: []model.Chain{{Quality: q}}, ChainTables: []model.ChainTable{{Quality: q}}, Paths: []model.PathHealth{{Quality: q, ObservedAt: at}}, Metrics: []model.TargetMetrics{{Quality: q, WindowEnd: at}}}
	for _, v := range []*model.DataQuality{&s.Nodes[0].Quality, &s.Targets[0].Quality, &s.Chains[0].Quality, &s.ChainTables[0].Quality, &s.Paths[0].Quality, &s.Metrics[0].Quality} {
		v.StaleAfter = at
		if ValidUntil(s, p) != at {
			t.Fatal("expiry must be exclusive")
		}
		*v = q
		v.ObservedAt = at.Add(-p.Guardrails.SnapshotMaxAge)
		if !ValidUntil(s, p).Equal(at) || EvidenceAfter(s, v.ObservedAt) {
			t.Fatal("sample age or event not enforced")
		}
		*v = q
	}
	if !EvidenceAfter(s, at.Add(-time.Nanosecond)) {
		t.Fatal("complete fresh sample rejected")
	}
}
