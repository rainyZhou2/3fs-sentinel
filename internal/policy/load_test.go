package policy

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadSinglePolicy(t *testing.T) {
	const valid = `apiVersion: storage.3fsrf.io/v1alpha1
kind: StorageReliabilityPolicy
metadata:
  name: test-policy
spec:
  clusterRef: test-cluster
  mode: recommend
  failureDomains:
    requiredChainSpread: node
  guardrails:
    minServingTargetsPerChain: 2
    maxAffectedChainRatio: 0
    maxProjectedTargetUtilization: 0.1
    maxConcurrentRecoveries: 1
    snapshotMaxAge: 1m
    requireApproval: true
    allowedActions: [Recommend]
  traffic:
    baselineWindow: 5m
    redistributionModels: [uniform]
  recovery:
    reserveProductionBandwidthPercent: 0
`
	path := filepath.Join(t.TempDir(), "policy.yaml")
	for _, tc := range []struct{ name, data string }{
		{"valid", valid},
		{"unknown version", strings.Replace(valid, "v1alpha1", "v2", 1)},
		{"unknown kind", strings.Replace(valid, "StorageReliabilityPolicy", "StorageCluster", 1)},
		{"missing guardrail", strings.Replace(valid, "    maxAffectedChainRatio: 0\n", "", 1)},
		{"empty redistribution models", strings.Replace(valid, "[uniform]", "[]", 1)},
		{"multiple documents", valid + "---\n" + valid},
		{"unknown field", valid + "    debug: true\n"},
		{"duplicate", valid + "    reserveProductionBandwidthPercent: 10\n"},
		{"over budget", valid + "#" + strings.Repeat(" ", 1<<20)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			p, err := LoadFile(path)
			if tc.name == "valid" {
				if err != nil || p.Name != "test-policy" || p.BaselineWindow != 5*time.Minute || p.Guardrails.SnapshotMaxAge != time.Minute {
					t.Fatalf("%+v, %v", p, err)
				}
			} else if err == nil {
				t.Fatal("accepted invalid policy")
			}
		})
	}
}
