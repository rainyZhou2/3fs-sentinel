package snapshot

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
	"strings"
	"testing"
	"time"
)

func TestReservedDomainIngest(t *testing.T) {
	at := time.Now().UTC()
	pin := "sha256:" + strings.Repeat("7", 64)
	q := model.DataQuality{Source: "admin_cli/list-targets", MappingVersion: model.StateMappingV1, Complete: true, ObservedAt: at}
	ok := true
	gateway := source{model.Fragment{Source: "admin", ObservedAt: at, Complete: true, Capabilities: model.CapabilitySet{ConfigVersion: "1", TopologyFingerprint: pin, ChainVersionCapture: true}, Nodes: []model.ServiceNode{{ID: "b", Role: "Storage", Quality: q}}, Targets: []model.Target{{ID: "2", NodeID: "b", State: model.Serving, RawPublicState: "SERVING", Quality: q}}}}
	report := telemetry.Report{Cluster: "east", Version: "v1", TopologyFingerprint: pin, Observed: at, Nodes: []telemetry.NodeMapping{{ID: "b", Rack: "r2"}}, Targets: []telemetry.TargetMapping{{ID: "2", NodeID: "b", Device: "disk2"}}, ReadProbe: &telemetry.ReadProbe{Healthy: &ok, Mode: "direct", Observed: at}, DataPathHealthy: &ok, Domains: []model.FailureDomain{{Type: "Node", ID: "ghost", NodeIDs: []string{"b"}}}}
	for _, kind := range []string{"Node", "node", "nOde", "PhysicalDevice", "SSD", "ssd"} {
		report.Domains[0].Type = kind
		if _, _, err := report.Encode(at); err == nil {
			t.Errorf("accepted reserved %q", kind)
		}
	}
	report.Domains = nil
	_, data, err := report.Encode(at)
	if err != nil {
		t.Fatal(err)
	}
	s, err := (Builder{Providers: []provider.Provider{gateway, source{data}}, Now: func() time.Time { return at }}).Build(t.Context(), "east")
	if err != nil || !s.Quality.Complete || s.ReadProbeMode(model.DefaultPolicy("east")) != "direct" {
		t.Fatal(err)
	}
	if _, err := graph.Build(s); err != nil {
		t.Fatal(err)
	}
	for _, d := range []model.FailureDomain{{Type: "Node", ID: "ghost", NodeIDs: []string{"b"}}, {Type: "rack", ID: "r", NodeIDs: []string{"missing"}}, {Type: "Rack", ID: "r", DeviceIDs: []string{"missing"}}} {
		s.FailureDomains = []model.FailureDomain{d}
		if _, err := graph.Build(s); err == nil {
			t.Errorf("accepted conflicting domain %+v", d)
		}
	}
}
