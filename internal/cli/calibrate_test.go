package cli

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestCalibrateEvidence(t *testing.T) {
	at := time.Now().UTC().Add(-3 * time.Hour).Truncate(time.Second)
	create := func(at time.Time, rate float64) map[string]any {
		base := writeLabSnapshot(t, healthySnapshot(t, at))
		analysis := filepath.Join(t.TempDir(), "analysis")
		runCLI(t, 0, "plan", "simulate", "--input", base, "--actions", writePlan(t, `[{"type":"FailNode","resourceId":"b"}]`), "-o", analysis)
		pred, m, err := artifact.ReadAnalysisWithManifest(analysis, artifact.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		post := healthySnapshot(t, at.Add(32*time.Minute))
		post.Targets[1].State, post.Targets[1].RawPublicState = model.Offline, "OFFLINE"
		for i := range post.Metrics {
			post.Metrics[i].ReadBPS = &rate
		}
		observed := writeLabSnapshot(t, post)
		_, o, err := artifact.ReadSnapshot(observed, artifact.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		record := forecast{Version: "v1", Cluster: pred.ClusterID, PreparedAt: at.Add(1 * time.Second), ValidUntil: at.Add(time.Minute), BaselineHash: pred.SnapshotHash, AnalysisHash: m.ContentHash, PolicyHash: pred.PolicyHash, SimulatorVersion: pred.SimulatorVersion, Action: pred.Input.Actions[0], Feasible: pred.FeasibleByModel}
		raw, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		return map[string]any{"prediction": writePlan(t, string(raw)), "id": at.Format("150405"), "baseline": base, "analysis": analysis, "analysisHash": m.ContentHash, "observed": observed, "observedHash": o.ContentHash, "eventAt": at.Add(20 * time.Second), "workload": "training"}
	}
	a, b := create(at, 15), create(at.Add(time.Hour), 19)
	m := map[string]any{"version": "v1", "maxReadMAEBps": 2, "cases": []any{a, b}}
	run := func(code int) string {
		data, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return string(runCLI(t, code, "lab", "calibrate", "--manifest", writePlan(t, string(data))))
	}
	if out := run(0); !strings.Contains(out, `"passed": true`) || !strings.Contains(out, `"meanAbsoluteErrorBps": 2`) || !strings.Contains(out, `"compared": 4`) {
		t.Fatal(out)
	}
	m["maxReadMAEBps"] = 1
	run(10)
	m["cases"] = []any{a, a}
	run(2)
	m["cases"] = []any{a}
	m["minRecoveryHitRate"] = 1
	run(10)
	s := healthySnapshot(t, at.Add(35*time.Minute))
	n := uint64(100)
	zero := 0.
	s.Recoveries = []model.RecoveryTask{{ID: "t", SourceTargetID: "a", DestinationTargetID: "b", PendingSyncBytes: &n, NetworkPathID: "p", NetworkProductionBPS: &zero, NetworkCapacityBPS: model.Estimate{Known: true, Unit: "B/s", Lower: 100, Upper: 100, Method: "measured", Confidence: "observed"}}}
	during := writeLabSnapshot(t, s)
	_, dm, err := artifact.ReadSnapshot(during, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	trace := func(duration time.Duration) string {
		data, err := json.Marshal(map[string]any{"version": "v1", "snapshotHash": dm.ContentHash, "completed": []any{map[string]any{"taskId": "t", "sampledAt": s.CreatedAt, "completedAt": s.CreatedAt.Add(duration)}}})
		if err != nil {
			t.Fatal(err)
		}
		return writePlan(t, string(data))
	}
	a["recovery"], a["trace"] = during, trace(2*time.Second)
	if out := run(0); !strings.Contains(out, `"recoveryHitRate": null`) || !strings.Contains(out, `"withinToleranceRate": 1`) || !strings.Contains(out, `"precommitVerified": false`) || !strings.Contains(out, `"acceptancePassed": false`) {
		t.Fatal(out)
	}
	a["trace"] = trace(15 * time.Second)
	run(10)
	delete(a, "trace")
	run(2)
	delete(a, "recovery")
	delete(m, "minRecoveryHitRate")
	a["eventAt"] = at.Add(time.Second)
	run(4)
	a["eventAt"] = at.Add(20 * time.Second)
	a["observedHash"] = b["observedHash"]
	run(3)
	a["observed"] = b["observed"]
	a["eventAt"] = at
	run(4)
	a["analysisHash"] = b["analysisHash"]
	run(3)
	delete(m, "maxReadMAEBps")
	run(2)
}
