package cli

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
)

func fieldSnapshot(t *testing.T, at time.Time) *model.ClusterSnapshot {
	t.Helper()
	s := healthySnapshot(t, at)
	s.Capabilities.TopologyFingerprint = "sha256:" + strings.Repeat("a", 64)
	s.Capabilities.SupportedRPCs = []string{"Capabilities", "ListNodes", "ListTargets", "ListChains", "ListChainTables"}
	s.Capabilities.Release = "e23f2af"
	healthy := true
	rate, zero := 8., 0.
	tel := telemetry.Report{Version: "v1", Cluster: s.ClusterID, TopologyFingerprint: s.Capabilities.TopologyFingerprint, Observed: s.ObservedAt, ReadProbe: &telemetry.ReadProbe{Healthy: &healthy, Observed: s.ObservedAt, Mode: "direct"}, DataPathHealthy: &healthy}
	for i := range s.Nodes {
		id := s.Nodes[i].ID
		s.Nodes[i].Role = "STORAGE"
		s.Nodes[i].Quality.Source = "admin_cli/list-nodes"
		s.Targets[i].DiskIndex = new(int64)
		s.Targets[i].Quality.Source = "admin_cli/list-targets"
		tel.Nodes = append(tel.Nodes, telemetry.NodeMapping{ID: id, Rack: id})
		tel.Targets = append(tel.Targets, telemetry.TargetMapping{ID: id, NodeID: id, Device: id})
		tel.Devices = append(tel.Devices, telemetry.Device{ID: id, NodeID: id, Observed: &s.ObservedAt, Kind: "NVMe", Healthy: &healthy, Throughput: &rate}, telemetry.Device{ID: "port" + id, NodeID: id, Observed: &s.ObservedAt, Kind: "RDMA", Healthy: &healthy, Throughput: &rate, Errors: &zero})
		m := &s.Metrics[i]
		m.ChainID = s.Chains[0].ID
		m.QueryID = model.TargetIOQuery
		m.Quality.RawReference = "sha256:" + strings.Repeat("c", 64)
		m.SchemaVersion = "3fs-counters-v1"
		m.Aggregation = "counter_delta_per_second_sum"
		m.Quality.Source = "clickhouse"
	}
	_, f, err := tel.Encode(s.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	s.Chains[0].Quality.Source = "admin_cli/list-chains"
	s.ChainTables[0].Quality.Source = "admin_cli/list-chain-tables"
	s.Paths[0].Quality.Source = "admin"
	s.Paths[1].Quality.Source = "foundationdb/status-json"
	s.Paths[2] = f.Paths[0]
	s.Paths[3].Quality.Source = "clickhouse"
	s.Paths = append(s.Paths, f.Paths[1:]...)
	return s
}

func TestLabVerifySources(t *testing.T) {
	s := fieldSnapshot(t, time.Now())
	check := func(code int, s *model.ClusterSnapshot, args ...string) string {
		out := runCLI(t, code, append([]string{"lab", "verify", "--input", writeLabSnapshot(t, s), "--release", "e23f2af"}, args...)...)
		var r struct {
			Passed                                                    bool
			StorageNodes, RDMANodes, NVMeTargets, ClickHousePositions int
		}
		if err := json.Unmarshal(out, &r); err != nil || r.Passed != (code == 0) || code == 0 && (r.StorageNodes != 3 || r.RDMANodes != 3 || r.NVMeTargets != 3 || r.ClickHousePositions != len(s.Targets)-len(s.Recoveries)) {
			t.Fatal(err, string(out))
		}
		return string(out)
	}
	check(0, s)
	check(10, s, "--require-recovery")
	for name, change := range map[string]func(*model.ClusterSnapshot){
		"ManagementPathUnavailable": func(c *model.ClusterSnapshot) { c.Paths[0].Quality.Source = "unknown" },
		"DeviceSampleUnavailable":   func(c *model.ClusterSnapshot) { c.Paths[5].ObservedAt = c.Paths[5].ObservedAt.Add(-time.Second) },
		"ExpiredBudget":             func(c *model.ClusterSnapshot) { c.Metrics[0].Quality.StaleAfter = c.CreatedAt.Add(time.Nanosecond) },
		"ReleaseMismatch":           func(c *model.ClusterSnapshot) { c.Capabilities.Release = "other" },
		"UnboundNVMe":               func(c *model.ClusterSnapshot) { c.Targets[0].DiskIndex = nil },
		"MissingRDMA":               func(c *model.ClusterSnapshot) { c.Paths = c.Paths[:len(c.Paths)-1] },
		"MissingClickHouse":         func(c *model.ClusterSnapshot) { c.Metrics[1].Quality.Source = "external" },
		"ReadProbeUnavailable":      func(c *model.ClusterSnapshot) { c.Paths[4].Quality.RawReference = "sha256:" + strings.Repeat("f", 64) },
		"StaleObservation":          func(c *model.ClusterSnapshot) { c.Quality.StaleAfter = c.CreatedAt },
	} {
		c := s.Clone()
		change(c)
		if out := check(10, c); !strings.Contains(out, name) {
			t.Fatal(name, out)
		}
	}
	b := s.Clone()
	b.Paths[4].Detail = `{"mode":"buffered"}`
	check(10, b)
	check(0, b, "--allow-buffered-probe")
	r := syncSnapshot(s)
	if out := check(0, r, "--require-recovery"); !strings.Contains(out, fmt.Sprintf(`"measuredTasks": %d`, 1)) {
		t.Fatal(out)
	}
	r.Recoveries[0].Evidence = nil
	check(10, r, "--require-recovery")
}

func syncSnapshot(s *model.ClusterSnapshot) *model.ClusterSnapshot {
	s = s.Clone()
	s.Targets[1].State, s.Targets[1].RawPublicState = model.Syncing, "SYNCING"
	n, zero := uint64(100), uint64(0)
	source := s.Metrics[0]
	production := 0.
	s.Recoveries = []model.RecoveryTask{{ID: "r1", SourceTargetID: "a", DestinationTargetID: "b", PendingSyncBytes: &n, NetworkPathID: "p", NetworkProductionBPS: &production, NetworkCapacityBPS: model.Estimate{Known: true, Unit: "B/s", Lower: 100, Upper: 100, Method: "measured", Confidence: "MetricEstimated"}, Evidence: &model.RecoveryEvidence{Source: model.ProgressSource, ChainID: s.Chains[0].ID, ChainVersion: s.Chains[0].Version, ObservedAt: s.CreatedAt, WindowStart: source.WindowStart, WindowEnd: source.WindowEnd, TotalBytes: &n, CompletedBytes: &zero}}}
	return s
}

func TestRecommendationNeedsDirectProbe(t *testing.T) {
	for _, mode := range []string{"buffered", "missing", "direct", "foreign"} {
		t.Run(mode, func(t *testing.T) {
			s := fieldSnapshot(t, time.Now().UTC())
			code := 10
			switch mode {
			case "buffered":
				s.Paths[4].Detail = `{"mode":"buffered"}`
			case "missing":
				s.Paths = append(s.Paths[:4], s.Paths[5:]...)
			case "foreign":
				s.Paths[4].Quality.RawReference = "foreign"
			case "direct":
				code = 0
			}
			dir := writeLabSnapshot(t, s)
			runCLI(t, code, "doctor", "--input", dir)
			runCLI(t, code, "plan", "schedule", "--input", dir, "--node", "b")
		})
	}
	runCLI(t, 2, "lab", "verify", "--server", "https://invalid.invalid", "--token-file", "missing", "--cluster", "lab", "--release", "e23f2af", "--allow-buffered-probe")
}
