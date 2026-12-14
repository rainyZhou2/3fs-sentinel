package cli

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func labJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func pinnedCapture(t *testing.T, s *model.ClusterSnapshot) (string, string) {
	t.Helper()
	dir := writeLabSnapshot(t, s)
	_, m, err := artifact.ReadSnapshot(dir, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	return dir, m.ContentHash
}

func TestClosedDrill(t *testing.T) {
	at := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	base := fieldSnapshot(t, at)
	post := fieldSnapshot(t, at.Add(32*time.Minute))
	post.Targets[1].State, post.Targets[1].RawPublicState = model.Offline, "OFFLINE"
	rate := 15.
	for i := range post.Metrics {
		post.Metrics[i].ReadBPS = &rate
	}
	during := syncSnapshot(fieldSnapshot(t, at.Add(35*time.Minute)))
	rejoin := fieldSnapshot(t, at.Add(70*time.Minute))
	testClosedDrill(t, base, post, during, rejoin)
}

func testClosedDrill(t *testing.T, base, post, during, rejoin *model.ClusterSnapshot) {
	t.Helper()
	at := base.CreatedAt
	baseline, hash := pinnedCapture(t, base)
	analysis := filepath.Join(t.TempDir(), "analysis")
	runCLI(t, 0, "plan", "simulate", "--input", baseline, "--actions", writePlan(t, `[{"type":"FailNode","resourceId":"b"}]`), "-o", analysis)
	pred, m, err := artifact.ReadAnalysisWithManifest(analysis, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	criteria := map[string]any{"version": "v2", "release": "e23f2af", "id": "case1", "workload": "train", "maxReadMAEBps": 0, "minRecoveryHitRate": 1}
	rec := map[string]any{"version": "v2", "criteria": criteria, "clusterId": pred.ClusterID, "preparedAt": at.Add(time.Second), "validUntil": at.Add(time.Minute), "baselineHash": hash, "analysisHash": m.ContentHash, "policyHash": pred.PolicyHash, "simulatorVersion": pred.SimulatorVersion, "action": pred.Input.Actions[0], "feasibleByModel": pred.FeasibleByModel}
	d := map[string]any{"id": "case1", "workload": "train", "eventAt": at.Add(20 * time.Second), "baseline": baseline, "analysis": analysis, "analysisHash": m.ContentHash, "prediction": writePlan(t, labJSON(t, rec))}
	d["observed"], d["observedHash"] = pinnedCapture(t, post)
	d["recovery"], d["recoveryHash"] = pinnedCapture(t, during)
	d["rejoined"], d["rejoinedHash"] = pinnedCapture(t, rejoin)
	manifest := map[string]any{"version": "v2", "release": "e23f2af", "maxReadMAEBps": 0, "minRecoveryHitRate": 1, "cases": []any{d}}
	trace := func(elapsed time.Duration) {
		data := labJSON(t, map[string]any{"version": "v1", "snapshotHash": d["recoveryHash"], "completed": []any{map[string]any{"taskId": "r1", "sampledAt": during.CreatedAt, "completedAt": during.CreatedAt.Add(elapsed)}}})
		d["trace"], d["traceHash"] = writePlan(t, data), fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(data)))
	}
	run := func(code int) string {
		return string(runCLI(t, code, "lab", "calibrate", "--manifest", writePlan(t, labJSON(t, manifest))))
	}
	trace(2 * time.Second)
	if out := run(0); !strings.Contains(out, `"recoveryHitRate": null`) || !strings.Contains(out, `"withinToleranceRate": 1`) || !strings.Contains(out, `"precommitVerified": false`) || !strings.Contains(out, `"acceptancePassed": false`) || !strings.Contains(out, d["rejoinedHash"].(string)) || !strings.Contains(out, `"meanAbsoluteErrorBps": 0`) {
		t.Fatal(out)
	}
	manifest["maxReadMAEBps"] = 10
	run(3)
	manifest["maxReadMAEBps"] = 0
	for _, k := range []string{"recoveryHash", "traceHash", "rejoinedHash", "prediction"} {
		orig := d[k]
		delete(d, k)
		run(2)
		if k != "prediction" {
			d[k] = hash
			run(3)
		}
		d[k] = orig
	}
	trace(15 * time.Second)
	run(10)
	trace(rejoin.CreatedAt.Sub(during.CreatedAt))
	run(4)
	trace(2 * time.Second)
	bad := rejoin.Clone()
	bad.Targets[1].State, bad.Targets[1].RawPublicState = model.Offline, "OFFLINE"
	d["rejoined"], d["rejoinedHash"] = pinnedCapture(t, bad)
	run(4)
	bad = rejoin.Clone()
	bad.Paths[4].Detail = `{"mode":"buffered"}`
	d["rejoined"], d["rejoinedHash"] = pinnedCapture(t, bad)
	run(4)
}
