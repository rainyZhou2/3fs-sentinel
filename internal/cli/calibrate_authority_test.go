package cli

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestAuditCalibration(t *testing.T) {
	at := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	m, rec := receiptFixture(t, at, false, time.Minute)
	public, private := receiptKeys(t)
	signed, err := signReceipt(private, fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(labJSON(t, rec)))), rec, rec.PreparedAt.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	d := &m.Cases[0]
	d.Receipt = writePlan(t, labJSON(t, signed))
	full, _, err := artifact.ReadSnapshot(d.Observed, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	partial := faultCapture(t, full.CreatedAt)
	partial.Nodes[1].Rack, partial.Targets[1].PhysicalDevice = "", ""
	partial.Paths = slices.DeleteFunc(partial.Paths, func(p model.PathHealth) bool { return p.Path == "NVMe/b" || p.Path == "RDMA/portb" })
	partial.Paths[2].State, partial.Paths[2].Quality.Complete = "Unknown", false
	partial.MissingData = append(partial.MissingData, model.MissingData{Source: "telemetry", Resource: "b", Field: "nodeReport", Reason: model.NodeTimeout, ObservedAt: partial.ObservedAt})
	for prefix, observed := range map[string]*model.ClusterSnapshot{"": full, "Partial/": partial} {
		management := slices.IndexFunc(observed.Paths, func(path model.PathHealth) bool { return path.Path == "ManagementPath" })
		if management < 0 {
			t.Fatal("missing management path in fixture")
		}
		for name, mutate := range map[string]func(*model.ClusterSnapshot){
			"Valid":             nil,
			"UntrustedOffline":  func(s *model.ClusterSnapshot) { s.Targets[1].Quality.Source = "telemetry" },
			"UntrustedSurvivor": func(s *model.ClusterSnapshot) { s.Targets[0].Quality.Source = "telemetry" },
			"NoAdmin": func(s *model.ClusterSnapshot) {
				s.Paths[management].State = "Unknown"
				s.Capabilities.TopologyFingerprint = ""
				s.Capabilities.SupportedRPCs = nil
			},
			"ManagementUnavailable": func(s *model.ClusterSnapshot) { s.Paths[management].State = "Unknown" },
			"ManagementSource":      func(s *model.ClusterSnapshot) { s.Paths[management].Quality.Source = "telemetry" },
			"NoFingerprint":         func(s *model.ClusterSnapshot) { s.Capabilities.TopologyFingerprint = "" },
			"ForeignFingerprint": func(s *model.ClusterSnapshot) {
				s.Capabilities.TopologyFingerprint = s.Capabilities.TopologyFingerprint[:len(s.Capabilities.TopologyFingerprint)-1] + "b"
			},
			"MissingRPC": func(s *model.ClusterSnapshot) {
				s.Capabilities.SupportedRPCs = slices.Delete(s.Capabilities.SupportedRPCs, 2, 3)
			},
			"ChainVersionsUnknown":  func(s *model.ClusterSnapshot) { s.Capabilities.ChainVersionCapture = false },
			"ConfigVersion":         func(s *model.ClusterSnapshot) { s.Capabilities.ConfigVersion = "2" },
			"UntrustedNode":         func(s *model.ClusterSnapshot) { s.Nodes[1].Quality.Source = "telemetry" },
			"UntrustedChain":        func(s *model.ClusterSnapshot) { s.Chains[0].Quality.Source = "telemetry" },
			"UntrustedTable":        func(s *model.ClusterSnapshot) { s.ChainTables[0].Quality.Source = "telemetry" },
			"UnknownDiskSlot":       func(s *model.ClusterSnapshot) { s.Targets[1].DiskIndex = nil },
			"ChangedDiskSlot":       func(s *model.ClusterSnapshot) { *s.Targets[1].DiskIndex = 17 },
			"MissingSurvivorDevice": func(s *model.ClusterSnapshot) { s.Targets[0].PhysicalDevice = "" },
			"AtEvent":               func(s *model.ClusterSnapshot) { s.Targets[1].Quality.ObservedAt = d.Event },
			"PathBeforeEvent": func(s *model.ClusterSnapshot) {
				s.Paths[management].ObservedAt = d.Event.Add(-time.Second)
				s.Paths[management].Quality.ObservedAt = s.Paths[management].ObservedAt
			},
		} {
			t.Run(prefix+name, func(t *testing.T) {
				s := observed.Clone()
				code := 0
				if mutate != nil {
					mutate(s)
					code = 10
				}
				d.Observed, d.ObservedHash = pinnedCapture(t, s)
				out := runCLI(t, code, "lab", "calibrate", "--manifest", writePlan(t, labJSON(t, m)), "--receipt-key", public)
				var r calibration.Report
				if err := json.Unmarshal(out, &r); err != nil || !r.PrecommitVerified || r.Passed != (code == 0) || r.AcceptancePassed != (code == 0) || len(r.Trials) != 1 || len(r.Groups) != 1 {
					t.Fatal(err, string(out))
				}
				c := r.Trials[0].Comparison
				if (len(c.Limitations) == 0) != (code == 0) || len(c.Models) != 2 || (r.Groups[0].Scored == 1) != (code == 0) {
					t.Fatal(string(out))
				}
				for _, score := range c.Models {
					if code == 0 && (score.Compared != 2 || score.MAE == nil || *score.MAE != 0) || code != 0 && (score.Compared != 0 || score.MAE != nil) {
						t.Fatal(score)
					}
				}
			})
		}
	}
}
