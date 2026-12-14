package cli

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestAuditCrossRackMAE(t *testing.T) {
	start := time.Now().UTC().Add(-7 * time.Hour).Truncate(time.Second)
	threshold := 20.0
	m := drillManifest{Version: "v1", MaxReadMAE: &threshold}
	for i, rack := range []string{"rack-1", "rack-2", "rack-2", "rack-2"} {
		ts := start.Add(time.Duration(i) * time.Hour)
		s := fieldSnapshot(t, ts)
		s.Nodes[1].Rack = rack
		if i > 1 {
			for j := range s.Metrics {
				s.Metrics[j].Quality.RawReference = "sha256:" + strings.Repeat("d", 64)
			}
		}
		d := drillCase{ID: fmt.Sprint(i), Workload: "train", Event: ts.Add(15 * time.Second), Baseline: writeLabSnapshot(t, s), Analysis: filepath.Join(t.TempDir(), "analysis")}
		runCLI(t, 0, "plan", "simulate", "--input", d.Baseline, "--actions", writePlan(t, labJSON(t, []model.Action{{Type: model.FailNode, ResourceID: "b"}})), "-o", d.Analysis)
		_, am, err := artifact.ReadAnalysisWithManifest(d.Analysis, artifact.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		d.AnalysisHash = am.ContentHash
		post := fieldSnapshot(t, ts.Add(32*time.Minute))
		post.Nodes[1].Rack = rack
		if i > 1 {
			for j := range post.Metrics {
				post.Metrics[j].Quality.RawReference = s.Metrics[j].Quality.RawReference
			}
		}
		post.Targets[1].State, post.Targets[1].RawPublicState = model.Offline, "OFFLINE"
		rate := 15. + float64(i)*4
		for j := range post.Metrics {
			post.Metrics[j].ReadBPS = &rate
		}
		d.Observed, d.ObservedHash = pinnedCapture(t, post)
		m.Cases = append(m.Cases, d)
	}
	out := runCLI(t, 0, "lab", "calibrate", "--manifest", writePlan(t, labJSON(t, m)))
	var report calibration.Report
	if err := json.Unmarshal(out, &report); err != nil || len(report.Quality) != 3 {
		t.Fatal("measurements from different racks were pooled", err, report.Quality)
	}
	for _, series := range report.Quality[:2] {
		if series.Scored != 1 || len(series.Events) != 1 || series.Events[0].Change != nil {
			t.Fatal(series)
		}
	}
	last := report.Quality[2]
	if last.Scored != 2 || len(last.Events) != 2 || last.Events[1].Change["uniform"] != 4 {
		t.Fatal(last)
	}
}
