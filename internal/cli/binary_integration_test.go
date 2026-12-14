//go:build integration

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestBinaryReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	binary := filepath.Join(t.TempDir(), "3fsrctl")
	if output, err := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", binary, "../../cmd/3fsrctl").CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v %s", err, output)
	}
	input, manifest := cliSnapshot(t, time.Unix(1700000000, 0))
	analysis := filepath.Join(t.TempDir(), "analysis")
	plan := writePlan(t, failPlan)
	simulate := exec.CommandContext(ctx, binary, "plan", "simulate", "--input", input, "-f", plan, "-o", analysis)
	var stderr bytes.Buffer
	simulate.Stderr = &stderr
	data, err := simulate.Output()
	if err == nil || simulate.ProcessState == nil || simulate.ProcessState.ExitCode() != 10 || !bytes.Contains(stderr.Bytes(), []byte("guardrail failed")) {
		t.Fatalf("simulate: %v, %s", err, stderr.String())
	}
	var bundle model.AnalysisBundle
	if err := json.Unmarshal(data, &bundle); err != nil || bundle.FeasibleByModel || bundle.SnapshotHash != manifest.ContentHash {
		t.Fatalf("invalid simulation: %v", err)
	}
	hash, err := model.CanonicalHash(bundle)
	if err != nil {
		t.Fatal(err)
	}
	data, err = exec.CommandContext(ctx, binary, "plan", "replay", "--input", input, "--analysis", analysis).CombinedOutput()
	if err != nil {
		t.Fatalf("replay: %v %s", err, data)
	}
	var replay map[string]string
	if err := json.Unmarshal(data, &replay); err != nil || replay["replay"] != "identical" || replay["hash"] != hash {
		t.Fatalf("replay mismatch: %v %s", err, data)
	}
}
