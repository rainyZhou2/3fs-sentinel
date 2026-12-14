package cli

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type auditResponse string

func (body auditResponse) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(body)))}, nil
}

func TestAuditRejoinCLIConflictingChecks(t *testing.T) {
	old := http.DefaultTransport
	defer func() { http.DefaultTransport = old }()
	hash := "sha256:" + strings.Repeat("a", 64)
	verification := maintenance.Verification{PlanUID: "p", AnalysisHash: hash, Before: hash, After: hash, PolicyHash: hash, Nodes: []string{"b"}, ValidUntil: time.Now().Add(time.Minute), Rejoined: true, Checks: []model.FeasibilityCheck{{Dimension: "Topology", Status: "Blocked", Reasons: []string{"target unavailable"}}}}
	body, err := json.Marshal(verification)
	if err != nil {
		t.Fatal(err)
	}
	http.DefaultTransport = auditResponse(body)
	runCLI(t, 4, "plan", "review-rejoin", "wave", "--server", "https://controller.invalid", "--token-file", writePlan(t, "test"), "--uid", "p", "--analysis-hash", hash)
}

func TestVerifyRejoinArchive(t *testing.T) {
	old := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = old })
	hash := func(a string) string { return "sha256:" + strings.Repeat(a, 64) }
	v := maintenance.Verification{PlanUID: "p", AnalysisHash: hash("a"), Before: hash("b"), After: hash("c"), PolicyHash: hash("d"), Nodes: []string{"b"}, ValidUntil: time.Now().Add(time.Minute), Rejoined: true}
	for _, dimension := range []string{"Snapshot", "Topology", "ManagementPath", "MetadataPath", "DataPath", "ObservabilityPath", "Traffic", "AffectedChains", "Recovery"} {
		status := "Pass"
		if dimension == "AffectedChains" || dimension == "Recovery" {
			status = "NotApplicable"
		}
		v.Checks = append(v.Checks, model.FeasibilityCheck{Dimension: dimension, Status: status})
	}
	base := []string{"plan", "review-rejoin", "wave", "--server", "https://controller.invalid", "--token-file", writePlan(t, "test"), "--uid", "p", "--analysis-hash", v.AnalysisHash}
	body := labJSON(t, v)
	for _, bad := range []string{
		strings.Replace(body, "Pass", "Blocked", 1),
		strings.Replace(body, "{", `{"beforeObservedAt":"2026-01-01T00:00:00Z","afterObservedAt":"2025-01-01T00:00:00Z",`, 1),
		strings.Replace(strings.Replace(body, "Pass", "Blocked", 1), `"rejoined":true`, `"rejoined":null`, 1),
		strings.Replace(body, v.After, v.Before, 1),
		strings.Replace(body, "{", `{"rejoined":false,`, 1),
		strings.Replace(body, "Topology", "Snapshot", 1),
	} {
		http.DefaultTransport = auditResponse(bad)
		runCLI(t, 4, base...)
	}
	http.DefaultTransport = auditResponse(strings.Replace(body, "{", `{"futureField":12,`, 1))
	path := filepath.Join(t.TempDir(), "record.json")
	args := append(base, "--archive", path, "--change-ref", "change-1")
	runCLI(t, 0, args...)
	runCLI(t, 5, args...)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256(data))
	check := []string{"plan", "inspect-rejoin", "--input", path, "--digest", digest}
	out := runCLI(t, 0, check...)
	if !strings.Contains(string(out), "change-1") || !strings.Contains(string(out), v.After) {
		t.Fatal(string(out))
	}
	if err := os.WriteFile(path, append(data, 32), 0600); err != nil {
		t.Fatal(err)
	}
	runCLI(t, 3, check...)
}

func TestReplayArchivedObservation(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	a := writeLabSnapshot(t, batchSnapshot(t, now.Add(-20*time.Second)))
	b := writeLabSnapshot(t, batchSnapshot(t, now.Add(-5*time.Second)))
	s, m, p, g, err := loadGraph(a, "")
	if err != nil {
		t.Fatal(err)
	}
	_, n, _, post, err := loadGraph(b, "")
	if err != nil {
		t.Fatal(err)
	}
	in, err := maintenance.Baseline(s, m.ContentHash, p, s.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	v, err := maintenance.Verify(t.Context(), g, post, in, n.ContentHash, []string{"b"}, now)
	if err != nil || !v.Rejoined || !v.BeforeObservedAt.Equal(s.ObservedAt) || !v.AfterObservedAt.Equal(post.Snapshot().ObservedAt) {
		t.Fatal(err, v)
	}
	v.PlanUID = "recorded-uid"
	v.AnalysisHash = "sha256:" + strings.Repeat("c", 64)
	prev := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = prev })
	http.DefaultTransport = auditResponse(labJSON(t, v))
	path := filepath.Join(t.TempDir(), "record.json")
	runCLI(t, 0, "plan", "review-rejoin", "wave", "--server", "https://controller.invalid", "--token-file", writePlan(t, "test"), "--uid", v.PlanUID, "--analysis-hash", v.AnalysisHash, "--archive", path, "--change-ref", "external-111")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"plan", "inspect-rejoin", "--input", path, "--digest", fmt.Sprintf("sha256:%x", sha256.Sum256(data)), "--before", a, "--after"}
	out := runCLI(t, 0, append(args, b)...)
	if !strings.Contains(strings.Join(strings.Fields(string(out)), ""), `"replayed":true`) {
		t.Fatal(string(out))
	}
	runCLI(t, 4, append(args, a)...)
}
