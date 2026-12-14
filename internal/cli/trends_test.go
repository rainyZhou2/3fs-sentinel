package cli

import (
	"bytes"
	"os"
	"testing"
	"time"
)

func TestHistoryLoadsOnePolicyAndVerifiedArtifacts(t *testing.T) {
	old := healthySnapshot(t, time.Unix(1700000000, 0))
	next := healthySnapshot(t, time.Unix(1700000005, 0))
	first, last := writeLabSnapshot(t, old), writeLabSnapshot(t, next)
	raw, err := os.ReadFile("../../test/lab/policy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	file := writePlan(t, string(bytes.Replace(raw, []byte("clusterRef: lab"), []byte("clusterRef: east"), 1)))
	query := []string{"history", "--policy", file, "--input", first, "--input", last}
	result := runCLI(t, 0, query...)
	for _, key := range []string{"recomputed", "policyHash", "lab-recommend", "frames", "peakReadBps", "delta"} {
		if !bytes.Contains(result, []byte(key)) {
			t.Errorf("missing history field %s", key)
		}
	}
	runCLI(t, 2, "history", "--input", first)
	runCLI(t, 2, append(query, "--affected-only")...)
	runCLI(t, 2, append(query, "--limit", "0")...)
	if data := runCLI(t, 4, append(query, "--input", first)...); len(data) != 0 {
		t.Fatal("partial results emitted")
	}
	runCLI(t, 4, "history", "--policy", "../../test/lab/policy.yaml", "--input", first)
	overridden := runCLI(t, 0, "history", "--cluster-id", "east", "--policy", "../../test/lab/policy.yaml", "--input", first)
	if !bytes.Contains(overridden, []byte(`"policyClusterRef": "lab"`)) || !bytes.Contains(overridden, []byte(`"clusterId": "east"`)) {
		t.Fatal(string(overridden))
	}
	if err := os.Chmod(last+"/cluster.json", 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(last+"/cluster.json", []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if data := runCLI(t, 3, query...); len(data) != 0 {
		t.Fatal("partial results emitted on corruption")
	}
}
