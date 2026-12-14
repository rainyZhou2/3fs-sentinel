package snapshot

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"testing"
)

func TestMetricOwnership(t *testing.T) {
	m := model.TargetMetrics{TargetID: "id", Aggregation: "sum", SchemaVersion: "1", BackgroundWrite: new(float64), Quality: model.DataQuality{Complete: true}}
	for _, field := range []string{"aggregation", "schema", "background", "valid"} {
		s := &model.ClusterSnapshot{Metrics: []model.TargetMetrics{m}}
		n := m
		n.BackgroundWrite = nil
		n.SafeReadBPS = new(float64)
		switch field {
		case "aggregation":
			n.Aggregation = "avg"
		case "schema":
			n.SchemaVersion = "2"
		case "background":
			n.BackgroundWrite = new(float64)
		}
		mergeMetrics(s, model.Fragment{Source: "telemetry", Metrics: []model.TargetMetrics{n}})
		if (len(s.MissingData) > 0) != (field != "valid") || s.Metrics[0].Quality.Complete != (field == "valid") {
			t.Error(field)
		}
	}
}

func TestDiscardTelemetryOnTopologyDrift(t *testing.T) {
	for _, pin := range []string{"captured", "changed", ""} {
		s := &model.ClusterSnapshot{ClusterID: "lab", Capabilities: model.CapabilitySet{TopologyFingerprint: "captured"}, Targets: []model.Target{{ID: "t", NodeID: "n"}}}
		f := model.Fragment{Source: "telemetry", Capabilities: model.CapabilitySet{TopologyFingerprint: pin}, Targets: []model.Target{{ID: "t", NodeID: "n", PhysicalDevice: "ssd"}}, Paths: []model.PathHealth{{Path: "DataPath", State: "Healthy"}}}
		mergeFragment(s, f)
		if pin == "changed" {
			if len(s.MissingData) != 1 || s.Targets[0].PhysicalDevice != "" || len(s.Paths) != 0 || !s.ConfigChangedDuringCapture {
				t.Fatal("stale mapping or path leaked into snapshot")
			}
		} else if len(s.MissingData) != 0 || s.Targets[0].PhysicalDevice != "ssd" || len(s.Paths) != 1 {
			t.Fatal("lost matching or legacy telemetry")
		}
	}
}
