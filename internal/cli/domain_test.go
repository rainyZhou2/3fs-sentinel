package cli

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"os"
	"strings"
	"testing"
	"time"
)

func TestRejectGhostBatch(t *testing.T) {
	at := time.Now().UTC().Truncate(time.Second)
	s := batchSnapshot(t, at.Add(-10*time.Second))
	s.FailureDomains = []model.FailureDomain{{ID: "ghost", Type: "Node", NodeIDs: []string{"b"}}}
	dir := writeLabSnapshot(t, s)
	policy, err := os.ReadFile("../../test/lab/policy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	p := writePlan(t, strings.NewReplacer("requiredChainSpread: node", "requiredChainSpread: rack", "maxAffectedChainRatio: 0.1", "maxAffectedChainRatio: 1", "clusterRef: lab", "clusterRef: east").Replace(string(policy)))
	runCLI(t, 3, "plan", "schedule", "--input", dir, "--policy", p, "--node", "ghost")
	runCLI(t, 3, "plan", "verify-rejoin", "--input", dir, "--after", dir, "--policy", p, "--node", "ghost")
}
