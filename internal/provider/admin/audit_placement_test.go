package admin

import (
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestAuditFingerprint(t *testing.T) {
	f := model.Fragment{Nodes: []model.ServiceNode{{ID: "b", Rack: "rack-1", NetworkDomain: "fabric1"}}, Targets: []model.Target{{ID: "b", NodeID: "b", DiskIndex: new(int64), PhysicalDevice: "nvme-1"}}}
	pin := fingerprint(f)
	f.Nodes[0].Rack = "rack-2"
	f.Nodes[0].NetworkDomain = "fabric2"
	f.Targets[0].PhysicalDevice = "nvme-2"
	if pin != fingerprint(f) {
		t.Fatal("enrichment changed the management fingerprint")
	}
}
