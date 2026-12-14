package cli

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestLabCompare(t *testing.T) {
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	base := healthySnapshot(t, at)
	event := at.Add(30 * time.Second).Format(time.RFC3339)
	after := healthySnapshot(t, at.Add(32*time.Minute))
	after.Targets[1].State = model.Offline
	after.Targets[1].RawPublicState = "OFFLINE"
	for i := range after.Metrics {
		r := 15.
		after.Metrics[i].ReadBPS = &r
	}
	dir := writeLabSnapshot(t, base)
	compare := func(code int, s *model.ClusterSnapshot) string {
		return string(runCLI(t, code, "lab", "compare", "Node", "b", "--input", dir, "--observed", writeLabSnapshot(t, s), "--event-at", event))
	}
	out := compare(0, after)
	for _, v := range []string{"proportional", "uniform", `"meanAbsoluteErrorBps": 0`, `"compared": 2`, `"matchedTargets": 1`, `"matchedChains": 1`} {
		if !strings.Contains(out, v) {
			t.Fatal(out)
		}
	}
	bad := after.Clone()
	bad.ClusterID = "other"
	compare(4, bad)
	compare(4, base)
	bad = after.Clone()
	bad.Metrics[0].WindowStart = at
	compare(10, bad)
	bad = after.Clone()
	bad.Targets[0].State = model.Offline
	bad.Targets[0].RawPublicState = "OFFLINE"
	compare(10, bad)
	bad = after.Clone()
	bad.Chains[0].OrderedTargetIDs = []string{"c", "b", "a"}
	compare(10, bad)
}

func TestLabRecovery(t *testing.T) {
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	s := healthySnapshot(t, at)
	n := uint64(100)
	zero := 0.
	s.Recoveries = []model.RecoveryTask{{ID: "t", SourceTargetID: "a", DestinationTargetID: "b", PendingSyncBytes: &n, NetworkPathID: "p", NetworkProductionBPS: &zero, NetworkCapacityBPS: model.Estimate{Known: true, Unit: "B/s", Lower: 100, Upper: 100, Method: "measured", Confidence: "observed"}}}
	dir := writeLabSnapshot(t, s)
	var m struct {
		Hash string `json:"contentHash"`
	}
	if err := json.Unmarshal(runCLI(t, 0, "snapshot", "verify", "--input", dir), &m); err != nil {
		t.Fatal(err)
	}
	run := func(code int, hash, id string, sec int) string {
		trace := fmt.Sprintf(`{"version":"v1","snapshotHash":%q,"completed":[{"taskId":%q,"sampledAt":%q,"completedAt":%q}]}`, hash, id, at.Format(time.RFC3339), at.Add(time.Duration(sec)*time.Second).Format(time.RFC3339))
		return string(runCLI(t, code, "lab", "recovery", "--input", dir, "--trace", writePlan(t, trace)))
	}
	if out := run(0, m.Hash, "t", 2); !strings.Contains(out, `"withinInterval": 0`) || !strings.Contains(out, `"meanAbsoluteErrorSeconds": 0`) || !strings.Contains(out, `"recoveryHitRate": null`) {
		t.Fatal(out)
	}
	if out := run(0, m.Hash, "t", 8); !strings.Contains(out, `"biasSeconds": -6`) || !strings.Contains(out, `"withinToleranceRate": null`) || !strings.Contains(out, `"absoluteRelativeError": 0.75`) {
		t.Fatal(out)
	}
	s.Recoveries[0].NetworkCapacityBPS.Lower = 50
	pointDir := dir
	var intervalHash string
	dir, intervalHash = pinnedCapture(t, s)
	if out := run(0, intervalHash, "t", 3); !strings.Contains(out, `"withinInterval": 1`) || !strings.Contains(out, `"recoveryHitRate": 1`) || strings.Contains(out, `"pointSummary"`) {
		t.Fatal(out)
	}
	run(10, intervalHash, "t", 8)
	dir = pointDir
	run(2, "wrong", "t", 2)
	run(2, m.Hash, "other", 2)
	run(2, m.Hash, "t", -2)
}

func TestPriorModelsCannotAuthorizeRevisedModel(t *testing.T) {
	s := healthySnapshot(t, time.Now())
	p := model.DefaultPolicy(s.ClusterID)
	hash, err := model.CanonicalHash(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, version := range []string{"recovery-v2", "recovery-v3"} {
		in := model.SimulationInput{SimulatorVersion: version, Policy: p, PolicyHash: hash, SnapshotHash: "sha256:" + strings.Repeat("1", 64)}
		if in.Validate() == nil {
			t.Errorf("stale recovery model %s accepted", version)
		}
	}
}

func TestLabRefusesExpiredAndConfoundedBaselines(t *testing.T) {
	at := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	base := healthySnapshot(t, at)
	post := healthySnapshot(t, at.Add(32*time.Minute))
	post.Targets[1].State, post.Targets[1].RawPublicState = model.Offline, "OFFLINE"
	dir := writeLabSnapshot(t, base)
	for _, tc := range []struct {
		reason string
		event  time.Time
		change func(*model.ClusterSnapshot)
	}{
		{"baseline expired", at.Add(time.Minute), nil},
		{"topology changed", at.Add(time.Second), func(s *model.ClusterSnapshot) { s.Nodes[1].Rack = "new" }},
		{"incomplete", at.Add(time.Second), func(s *model.ClusterSnapshot) { s.Quality.Complete = false }},
		{"peak recovery", at.Add(time.Second), func(s *model.ClusterSnapshot) {
			s.Recoveries = []model.RecoveryTask{{ID: "r", SourceTargetID: "a", DestinationTargetID: "b"}}
		}},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			after := post.Clone()
			if tc.change != nil {
				tc.change(after)
			}
			out := runCLI(t, 10, "lab", "compare", "Node", "b", "--input", dir, "--observed", writeLabSnapshot(t, after), "--event-at", tc.event.Format(time.RFC3339))
			if !strings.Contains(string(out), tc.reason) || !strings.Contains(string(out), `"compared": 0`) {
				t.Fatal(string(out))
			}
		})
	}
}
