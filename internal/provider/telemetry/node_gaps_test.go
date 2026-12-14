package telemetry

import (
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestNodeGapValidation(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	ok := true
	gap := NodeGap{ID: "stopped", Observed: now.Add(-time.Second), Reason: model.NodeUnreachable}
	report := Report{Version: "v1", Cluster: "lab", Observed: now, TopologyFingerprint: "sha256:" + strings.Repeat("b", 64), Nodes: []NodeMapping{{ID: "other", Rack: "r"}}, NodeGaps: []NodeGap{gap}, DataPathHealthy: &ok}
	_, f, err := report.Encode(now)
	if err != nil || f.Complete || len(f.Missing) != 1 || f.Missing[0].Resource != "stopped" || f.Missing[0].ObservedAt != gap.Observed || !f.ObservedAt.Equal(gap.Observed) || f.Paths[0].State != "Unknown" || f.Paths[0].Quality.Complete {
		t.Fatal(err, f)
	}
	for _, change := range []func(*Report){
		func(r *Report) { r.TopologyFingerprint = "" },
		func(r *Report) { r.NodeGaps[0].Observed = now.Add(time.Second) },
		func(r *Report) { r.NodeGaps[0].Reason = "ignored" },
		func(r *Report) { r.NodeGaps[0].ID = "other" },
		func(r *Report) { r.NodeGaps = append(r.NodeGaps, gap) },
		func(r *Report) { r.Targets = []TargetMapping{{ID: "t", NodeID: "stopped", Device: "disk"}} },
		func(r *Report) { r.NodeGaps = make([]NodeGap, 257) },
	} {
		bad := report
		bad.NodeGaps = []NodeGap{gap}
		change(&bad)
		if _, _, err := bad.Encode(now); err == nil {
			t.Error("accepted contradictory or unbound node coverage")
		}
	}
}
