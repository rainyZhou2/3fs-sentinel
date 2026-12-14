package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func cliSnapshot(t *testing.T, observed time.Time) (string, artifact.Manifest) {
	t.Helper()
	now := observed.UTC().Truncate(time.Second)
	q := model.DataQuality{Source: "3fs", ObservedAt: now, StaleAfter: now.Add(time.Minute), Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}
	s := &model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "east", ConfigVersion: "1", CreatedAt: now, ObservedAt: now, Capabilities: model.CapabilitySet{ConfigVersion: "1", ChainVersionCapture: true}, Quality: q, Nodes: []model.ServiceNode{{ID: "node1", ConfigVersion: "1", Role: "STORAGE", Quality: q}}, Targets: []model.Target{{ID: "target1", NodeID: "node1", RawPublicState: "SERVING", State: model.Serving, Quality: q}}, Chains: []model.Chain{{ID: "chain1", Version: "1", OrderedTargetIDs: []string{"target1"}, Quality: q}}, ChainTables: []model.ChainTable{{ID: "table1", Version: "1", ChainIDs: []string{"chain1"}, Quality: q}}}
	dir := filepath.Join(t.TempDir(), "snapshot")
	m, err := artifact.WriteSnapshot(dir, s)
	if err != nil {
		t.Fatal(err)
	}
	return dir, m
}

func runCLI(t *testing.T, expected int, args ...string) []byte {
	t.Helper()
	root := NewRootCommand()
	root.SetArgs(args)
	var out bytes.Buffer
	root.SetOut(&out)
	err := root.ExecuteContext(t.Context())
	code := 0
	if err != nil {
		code = 2
		var exitErr *ExitError
		if errors.As(err, &exitErr) {
			code = exitErr.Code
		}
	}
	if code != expected {
		t.Fatalf("%s: expected exit %d, got %d: %v", args[0], expected, code, err)
	}
	return out.Bytes()
}

func writePlan(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "maintenance.yaml")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

const failPlan = "action: {type: FailNode, resourceId: node1}\n"

func TestSimulateAndReplayCLI(t *testing.T) {
	dir, m := cliSnapshot(t, time.Now())
	forms := []string{failPlan, fmt.Sprintf(`apiVersion: storage.3fsrf.io/v1alpha1
kind: StorageMaintenancePlan
metadata:
  name: offline
spec:
  clusterRef: east
  policyRef: default
  snapshot:
    hash: %s
    observedAt: "%s"
    configVersion: "1"
  action:
    type: FailNode
    nodeID: node1
  approval:
    required: true
`, m.ContentHash, m.SourceStart.Format(time.RFC3339))}
	for _, plan := range forms {
		path := writePlan(t, plan)
		output := filepath.Join(t.TempDir(), "analysis")
		stdout := runCLI(t, 10, "plan", "simulate", "--input", dir, "-f", path, "-o", output)
		var printed model.AnalysisBundle
		if err := json.Unmarshal(stdout, &printed); err != nil || printed.SnapshotHash != m.ContentHash {
			t.Fatal("analysis output", err)
		}
		result := runCLI(t, 0, "plan", "replay", "--input", dir, "--analysis", output)
		var replay map[string]string
		if err := json.Unmarshal(result, &replay); err != nil || replay["replay"] != "identical" {
			t.Fatal("replay", err, string(result))
		}
		if err := os.Chmod(filepath.Join(output, artifact.AnalysisFile), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(output, artifact.AnalysisFile), []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
		runCLI(t, 3, "plan", "replay", "--input", dir, "--analysis", output)
	}
}

func TestInputContracts(t *testing.T) {
	dir, _ := cliSnapshot(t, time.Now())
	runCLI(t, 2, "snapshot", "verify", "--input", dir, "extra")
	runCLI(t, 2, "chain", "risk", "--input", dir, "--policy", filepath.Join(t.TempDir(), "absent"))
	runCLI(t, 2, "plan", "optimize", "--input", dir, "--chain", "chain1", "--max-evaluations", "-1")
	for _, extra := range []string{"clusterRef: wrong", "apiVersion: unknown", "policyRef: wrong", "configVersion: \"2\"", "snapshotHash: invalid", "approvedByHuman: true", "---\naction: {}"} {
		path := writePlan(t, failPlan+extra+"\n")
		runCLI(t, 2, "plan", "simulate", "--input", dir, "-f", path)
	}
	stale, _ := cliSnapshot(t, time.Now().Add(-time.Hour))
	historical := runCLI(t, 10, "plan", "simulate", "--input", stale, "-f", writePlan(t, failPlan))
	if !bytes.Contains(historical, []byte(`"offline": true`)) {
		t.Fatal("missing offline assessment label")
	}
}

func TestTokenAndURLValidation(t *testing.T) {
	for _, endpoint := range []string{"https://", "https://user@host", "https://host?q=x", "https://host#fragment", "http://example.com"} {
		if err := validateHTTPS(endpoint); err == nil {
			t.Errorf("unsafe endpoint accepted: %s", endpoint)
		}
	}
	for _, value := range []string{"a\nb", "a b", strings.Repeat("x", 65537)} {
		if _, err := readToken(writePlan(t, value)); err == nil {
			t.Error("invalid token accepted")
		}
	}
}

func TestCompositeActions(t *testing.T) {
	input, _ := cliSnapshot(t, time.Now())
	actions := writePlan(t, `[{"type":"FailNode","resourceId":"node1"},{"type":"SetTargetState","targetId":"target1","state":"Offline"}]`)
	out := filepath.Join(t.TempDir(), "analysis")
	runCLI(t, 10, "plan", "simulate", "--input", input, "--actions", actions, "-o", out)
	runCLI(t, 0, "plan", "replay", "--input", input, "--analysis", out)
	for _, bad := range []string{"[]", `[{"type":"FailNode","type":"FailSSD","resourceId":"x"}]`, `[{"type":"FailNode","unknown":true}]`} {
		runCLI(t, 2, "plan", "simulate", "--input", input, "--actions", writePlan(t, bad))
	}
}
