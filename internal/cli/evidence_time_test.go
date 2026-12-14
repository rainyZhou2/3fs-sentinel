package cli

import (
	"crypto/sha256"
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRejectExpiredDecisionEvidence(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	before := writeLabSnapshot(t, batchSnapshot(t, now.Add(-30*time.Second)))
	post := batchSnapshot(t, now.Add(-10*time.Second))
	post.Targets[1].Quality.StaleAfter = now.Add(-5 * time.Second)
	dir := writeLabSnapshot(t, post)
	runCLI(t, 4, "plan", "verify-rejoin", "--input", before, "--after", dir, "--node", "b")
	schedule := runCLI(t, 0, "plan", "schedule", "--input", dir, "--node", "b", "--secondary-node", "e")
	runCLI(t, 4, "plan", "batch", "--input", dir, "--schedule", writePlan(t, string(schedule)), "--name", "wave", "--batch", "1")
}
func TestRejectPreCompletionEvidence(t *testing.T) {
	at := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	m, rec := receiptFixture(t, at, false, time.Minute)
	public, private := receiptKeys(t)
	signed, err := signReceipt(private, fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(labJSON(t, rec)))), rec, rec.PreparedAt.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	d := &m.Cases[0]
	d.Receipt = writePlan(t, labJSON(t, signed))
	s := fieldSnapshot(t, at.Add(35*time.Minute+4*time.Second))
	s.Targets[1].Quality.ObservedAt = at.Add(35*time.Minute + time.Second)
	d.Rejoined, d.RejoinedHash = pinnedCapture(t, s)
	runCLI(t, 4, "lab", "calibrate", "--manifest", writePlan(t, labJSON(t, m)), "--receipt-key", public)
}
func TestRejectExpiredAuthorityReceipt(t *testing.T) {
	at := time.Now().UTC().Add(-10 * time.Second).Truncate(time.Second)
	m, rec := receiptFixture(t, at, false, time.Minute)
	d := m.Cases[0]
	base := fieldSnapshot(t, at)
	base.Targets[1].Quality.StaleAfter = at.Add(3 * time.Second)
	dir := t.TempDir()
	h, err := artifact.WriteSnapshot(filepath.Join(dir, "baseline"), base)
	if err != nil {
		t.Fatal(err)
	}
	runCLI(t, 0, "plan", "simulate", "--input", filepath.Join(dir, "baseline"), "--actions", writePlan(t, labJSON(t, []model.Action{rec.Action})), "-o", filepath.Join(dir, "analysis"))
	_, am, err := artifact.ReadAnalysisWithManifest(filepath.Join(dir, "analysis"), artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	rec.BaselineHash, rec.AnalysisHash = h.ContentHash, am.ContentHash
	if err := os.WriteFile(filepath.Join(dir, "prediction.json"), []byte(labJSON(t, rec)), 0600); err != nil {
		t.Fatal(err)
	}
	_, priv := receiptKeys(t)
	runCLI(t, 4, "lab", "receipt", "--drill", dir, "--criteria", writePlan(t, labJSON(t, m.criteria(d))), "--signing-key", priv)
}
