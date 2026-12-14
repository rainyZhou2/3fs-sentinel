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

func TestDoctorStaleIncomplete(t *testing.T) {
	dir, m := cliSnapshot(t, time.Now().Add(-time.Hour))
	out := string(runCLI(t, 10, "doctor", "--input", dir))
	for _, v := range []string{m.ContentHash, "Freshness", "MetadataPath", "fdbcli", "DataPath", "ObservabilityPath", "Traffic", "Topology", "remediation"} {
		if !strings.Contains(out, v) {
			t.Fatalf("missing %s: %s", v, out)
		}
	}
	runCLI(t, 3, "doctor", "--input", t.TempDir())
}

func healthySnapshot(t *testing.T, now time.Time) *model.ClusterSnapshot {
	t.Helper()
	dir, _ := cliSnapshot(t, now)
	s, _, err := artifact.ReadSnapshot(dir, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	q := s.Quality
	s.Nodes = nil
	s.Targets = nil
	s.Chains[0].OrderedTargetIDs = nil
	for _, id := range []string{"a", "b", "c"} {
		s.Nodes = append(s.Nodes, model.ServiceNode{ID: id, Quality: q, ConfigVersion: "1", Status: "HEARTBEAT_CONNECTED", Rack: id})
		s.Targets = append(s.Targets, model.Target{ID: id, NodeID: id, State: model.Serving, PhysicalDevice: id, RawPublicState: "SERVING", Quality: q})
		s.Chains[0].OrderedTargetIDs = append(s.Chains[0].OrderedTargetIDs, id)
		rate, capacity, zero := 10., 100., 0.
		s.Metrics = append(s.Metrics, model.TargetMetrics{TargetID: id, WindowStart: q.ObservedAt.Add(-30 * time.Minute), WindowEnd: q.ObservedAt, Aggregation: "mean", SchemaVersion: "1", ReadBPS: &rate, WriteBPS: &rate, SafeReadBPS: &capacity, SafeWriteBPS: &capacity, BackgroundRead: &zero, BackgroundWrite: &zero, Quality: q})
	}
	for _, path := range []string{"ManagementPath", "MetadataPath", "DataPath", "ObservabilityPath"} {
		s.Paths = append(s.Paths, model.PathHealth{Path: path, State: "Healthy", ObservedAt: q.ObservedAt, Quality: q})
	}
	return s
}

func writeLabSnapshot(t *testing.T, s *model.ClusterSnapshot) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "capture")
	if _, err := artifact.WriteSnapshot(dir, s); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestDoctorCoverageAndBudget(t *testing.T) {
	s := healthySnapshot(t, time.Now())
	var report struct {
		Ready                      bool
		Positions, UsablePositions int
	}
	if err := json.Unmarshal(runCLI(t, 0, "doctor", "--input", writeLabSnapshot(t, s)), &report); err != nil || !report.Ready || report.Positions != 3 || report.UsablePositions != 3 {
		t.Fatal(err, report)
	}
	c := s.Chains[0]
	c.ID = "shared"
	s.Chains = append(s.Chains, c)
	s.ChainTables[0].ChainIDs = append(s.ChainTables[0].ChainIDs, c.ID)
	if out := runCLI(t, 10, "doctor", "--input", writeLabSnapshot(t, s)); !strings.Contains(string(out), "PositionCoverage") {
		t.Fatal(string(out))
	}
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		s.Recoveries = append(s.Recoveries, model.RecoveryTask{ID: id, SourceTargetID: "a", DestinationTargetID: "b"})
	}
	if out := runCLI(t, 10, "doctor", "--input", writeLabSnapshot(t, s)); !strings.Contains(string(out), "Recovery") {
		t.Fatal(string(out))
	}
}
