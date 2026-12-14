package cli

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func receiptKeys(t *testing.T) (string, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	public, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return writePlan(t, string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: public}))), writePlan(t, string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private})))
}

func receiptFixture(t *testing.T, at time.Time, blocked bool, expiry time.Duration) (drillManifest, forecast) {
	t.Helper()
	dir := t.TempDir()
	snapshot := func(when time.Time) *model.ClusterSnapshot {
		s := fieldSnapshot(t, when)
		if blocked {
			s.Chains[0].OrderedTargetIDs = []string{"b", "a", "c"}
		}
		return s
	}
	s := snapshot(at)
	s.Metrics[0].Quality.StaleAfter = at.Add(expiry)
	threshold, read, tolerance := 1., 0., int64(1_000_000)
	d := drillCase{ID: "pinned", Workload: "train", Event: at.Add(20 * time.Second), Baseline: filepath.Join(dir, "baseline"), Analysis: filepath.Join(dir, "analysis"), Prediction: filepath.Join(dir, "prediction.json")}
	m := drillManifest{Version: "v3", Release: s.Capabilities.Release, MaxReadMAE: &read, MinHitRate: &threshold, PointToleranceNanos: &tolerance}
	base, err := artifact.WriteSnapshot(d.Baseline, s)
	if err != nil {
		t.Fatal(err)
	}
	code, kind := 0, model.FailNode
	if blocked {
		code, kind = 10, model.EvaluateMaintenance
	}
	action := model.Action{Type: kind, ResourceID: "b"}
	runCLI(t, code, "plan", "simulate", "--input", d.Baseline, "--actions", writePlan(t, labJSON(t, []model.Action{action})), "-o", d.Analysis)
	pred, am, err := artifact.ReadAnalysisWithManifest(d.Analysis, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	d.AnalysisHash = am.ContentHash
	record := forecast{Version: m.Version, Criteria: m.criteria(d), Cluster: s.ClusterID, PreparedAt: at.Add(time.Second), ValidUntil: at.Add(expiry), BaselineHash: base.ContentHash, AnalysisHash: am.ContentHash, PolicyHash: pred.PolicyHash, SimulatorVersion: pred.SimulatorVersion, Action: action, Feasible: pred.FeasibleByModel}
	if err := os.WriteFile(d.Prediction, []byte(labJSON(t, record)), 0600); err != nil {
		t.Fatal(err)
	}
	post := snapshot(at.Add(32 * time.Minute))
	post.Targets[1].State, post.Targets[1].RawPublicState = model.Offline, "OFFLINE"
	rate := 15.
	for i := range post.Metrics {
		post.Metrics[i].ReadBPS = &rate
	}
	d.Observed, d.ObservedHash = pinnedCapture(t, post)
	during := syncSnapshot(snapshot(at.Add(35 * time.Minute)))
	d.Recovery, d.RecoveryHash = pinnedCapture(t, during)
	d.Rejoined, d.RejoinedHash = pinnedCapture(t, snapshot(at.Add(70*time.Minute)))
	data := labJSON(t, map[string]any{"version": "v1", "snapshotHash": d.RecoveryHash, "completed": []any{map[string]any{"taskId": "r1", "sampledAt": during.CreatedAt, "completedAt": during.CreatedAt.Add(2001 * time.Millisecond)}}})
	d.Trace, d.TraceHash = writePlan(t, data), fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(data)))
	m.Cases = []drillCase{d}
	return m, record
}

func TestReceiptCommand(t *testing.T) {
	at := time.Now().UTC().Add(-3 * time.Second).Truncate(time.Second)
	m, rec := receiptFixture(t, at, false, time.Minute)
	public, private := receiptKeys(t)
	sign := func(code int) []byte {
		return runCLI(t, code, "lab", "receipt", "--drill", filepath.Dir(m.Cases[0].Prediction), "--criteria", writePlan(t, labJSON(t, rec.Criteria)), "--signing-key", private)
	}
	result := sign(0)
	key, err := readReceiptKey(public)
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(labJSON(t, rec))))
	if _, err := verifyReceipt(writePlan(t, string(result)), digest, key, rec.PreparedAt, time.Now().UTC().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(private, 0644); err != nil {
		t.Fatal(err)
	}
	sign(2)
	rec.Criteria.Workload = "other"
	sign(3)
}

func TestSignedCalibration(t *testing.T) {
	at := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	m, rec := receiptFixture(t, at, false, time.Minute)
	d := &m.Cases[0]
	public, private := receiptKeys(t)
	sign := func(when time.Time) drillReceipt {
		data := labJSON(t, rec)
		d.Prediction = writePlan(t, data)
		receipt, err := signReceipt(private, fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(data))), rec, when)
		if err != nil {
			t.Fatal(err)
		}
		d.Receipt = writePlan(t, labJSON(t, receipt))
		return receipt
	}
	run := func(code int, key string, more ...string) calibration.Report {
		t.Helper()
		args := []string{"lab", "calibrate", "--manifest", writePlan(t, labJSON(t, m))}
		if key != "" {
			args = append(args, "--receipt-key", key)
		}
		out := runCLI(t, code, append(args, more...)...)
		var r calibration.Report
		if code == 0 || code == 10 {
			if err := json.Unmarshal(out, &r); err != nil || len(r.Trials) != 1 || len(r.Groups) != 1 {
				t.Fatalf("%s: %v", out, err)
			}
		}
		return r
	}
	if r := run(10, public); r.PrecommitVerified || r.Passed || r.AcceptancePassed || r.Trials[0].ReceiptStatus != "MissingReceipt" {
		t.Fatal(r)
	}
	signed := sign(at.Add(2 * time.Second))
	if r := run(10, ""); r.PrecommitVerified || r.Passed || r.AcceptancePassed || r.Trials[0].ReceiptStatus != "MissingTrustRoot" {
		t.Fatal(r)
	}
	if r := run(0, public); !r.PrecommitVerified || !r.Passed || !r.AcceptancePassed || r.Trials[0].ReceiptStatus != "Verified" || r.Groups[0].HitRate != nil || *r.Groups[0].Points.ToleranceRate != 1 {
		t.Fatal(r)
	}
	if r := run(10, public, "--backtest"); r.Passed || r.AcceptancePassed || !r.BacktestOnly {
		t.Fatal(r)
	}
	other, _ := receiptKeys(t)
	run(3, other)
	signed.Signature[0] ^= 1
	d.Receipt = writePlan(t, labJSON(t, signed))
	run(3, public)
	sign(d.Event)
	run(4, public)
	*m.PointToleranceNanos = 999999
	sign(at.Add(2 * time.Second))
	if r := run(10, public); !r.PrecommitVerified || r.Passed || r.AcceptancePassed || *r.Groups[0].Points.ToleranceRate != 0 {
		t.Fatal(r)
	}
	*m.MinHitRate = 0
	d.Prediction = writePlan(t, labJSON(t, rec))
	run(3, public)
	*m.MinHitRate = 1
	*m.PointToleranceNanos = 1000000
	d.Prediction = writePlan(t, labJSON(t, rec))
	run(3, public)
	*m.PointToleranceNanos = -1
	run(2, public)
	m.PointToleranceNanos = nil
	run(2, public)
}

func TestBlockedHistoricalDrillAndEvidenceExpiry(t *testing.T) {
	at := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	m, rec := receiptFixture(t, at, true, time.Minute)
	m.Version, rec.Version, rec.Criteria.Version = "v2", "v2", "v2"
	m.PointToleranceNanos, rec.Criteria.PointToleranceNanos = nil, nil
	m.Cases[0].Prediction = writePlan(t, labJSON(t, rec))
	args := []string{"lab", "calibrate", "--manifest", writePlan(t, labJSON(t, m))}
	runCLI(t, 4, args...)
	out := runCLI(t, 10, append(args, "--backtest")...)
	var r calibration.Report
	if err := json.Unmarshal(out, &r); err != nil || !r.BacktestOnly || r.Passed || r.AcceptancePassed || len(r.Groups) != 1 || !r.Groups[0].Blocked || len(r.Trials[0].BlockedReasons) == 0 || r.Groups[0].Scored != 1 || r.Groups[0].Models[0].Compared != 2 {
		t.Fatal(err, string(out))
	}
	m, rec = receiptFixture(t, at, false, 10*time.Second)
	runCLI(t, 4, "lab", "calibrate", "--manifest", writePlan(t, labJSON(t, m)))
	rec.ValidUntil = at.Add(time.Minute)
	m.Cases[0].Prediction = writePlan(t, labJSON(t, rec))
	runCLI(t, 4, "lab", "calibrate", "--manifest", writePlan(t, labJSON(t, m)))
}
