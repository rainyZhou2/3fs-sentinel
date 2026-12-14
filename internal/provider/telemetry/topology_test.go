package telemetry

import (
	"strings"
	"testing"
	"time"
)

func TestLiveTopology(t *testing.T) {
	data := `{"version":"v1","clusterId":"lab","observedAt":"2026-01-01T00:00:00Z","nodes":[{"id":"1","rack":"r1","networkDomain":"net1"}],"targets":[{"id":"2","nodeId":"1","physicalDevice":"nvme1"}]}`
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f, err := decode(strings.NewReader(data), "lab", now)
	if err != nil || len(f.Nodes) != 1 || len(f.Targets) != 1 || f.Targets[0].PhysicalDevice != "nvme1" {
		t.Fatalf("%v %+v", err, f)
	}
	for _, bad := range []string{strings.Replace(data, "2026", "2027", 1), strings.Replace(data, "nvme1", "", 1), strings.Replace(data, "rack", "hostname", 1), strings.Replace(data, "net1\"", "net1\",\"rack\":\"r2\"", 1)} {
		if _, err := decode(strings.NewReader(bad), "lab", now); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestTelemetryMetrics(t *testing.T) {
	data := `{"version":"v1","clusterId":"lab","observedAt":"2026-01-01T00:00:00Z","metrics":[{"targetId":"1","windowStart":"2025-12-31T23:30:00Z","windowEnd":"2026-01-01T00:00:00Z","schemaVersion":"v1","aggregation":"sum","safeReadBps":100}]}`
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := decode(strings.NewReader(data), "lab", now); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{strings.Replace(data, "100", "-1", 1), strings.Replace(data, "sum", "", 1), strings.Replace(data, "100", "null", 1)} {
		if _, err := decode(strings.NewReader(invalid), "lab", now); err == nil {
			t.Error("accepted invalid metrics")
		}
	}
}
