package history_test

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/history"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/aiworkload"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestAuditMissingBreach(t *testing.T) {
	for _, tc := range []struct{ input, status, coOccurrence string }{
		{"", "Missing", "Unknown"}, {"null", "Null", "Unknown"}, {"false", "NotBreached", "NoBreach"}, {"true", "Breached", "Observed"},
	} {
		t.Run(tc.status, func(t *testing.T) {
			s := observed(0, 95)
			raw, err := json.Marshal(s.Workloads[1:2])
			if err != nil {
				t.Fatal(err)
			}
			var rows []map[string]json.RawMessage
			if err := json.Unmarshal(raw, &rows); err != nil {
				t.Fatal(err)
			}
			delete(rows[0], "sloBreached")
			if tc.input != "" {
				rows[0]["sloBreached"] = json.RawMessage(tc.input)
			}
			raw, err = json.Marshal(rows)
			if err != nil {
				t.Fatal(err)
			}
			parsed, err := aiworkload.Parse(raw)
			if err != nil {
				t.Fatal(err)
			}
			s.Workloads = parsed.Records
			dir := filepath.Join(t.TempDir(), "snapshot")
			manifest, err := artifact.WriteSnapshot(dir, s)
			if err != nil {
				t.Fatal(err)
			}
			restored, readManifest, err := artifact.ReadSnapshot(dir, artifact.DefaultLimits())
			if err != nil || readManifest.ContentHash != manifest.ContentHash {
				t.Fatal(err, readManifest)
			}
			raw, err = json.Marshal(restored.Workloads)
			if err != nil {
				t.Fatal(err)
			}
			var stored []map[string]json.RawMessage
			if err := json.Unmarshal(raw, &stored); err != nil || string(stored[0]["sloBreached"]) != tc.input {
				t.Errorf("stored SLO: %s, err=%v", stored[0]["sloBreached"], err)
			}
			j := query(t, history.Options{NodeID: "a"}, restored)[0].Workloads[0]
			if j.SLOStatus != tc.status || j.CoOccurrence != tc.coOccurrence || j.Mapping != "Trusted" || j.Exposure != "Exposed" || (j.SLOBreached != nil) != (tc.input == "true" || tc.input == "false") || j.SLOBreached != nil && *j.SLOBreached != (tc.input == "true") {
				t.Errorf("history SLO: %+v", j)
			}
		})
	}
}

func TestAuditSameWindow(t *testing.T) {
	for _, shift := range []time.Duration{0, -time.Second} {
		t.Run(shift.String(), func(t *testing.T) {
			a, b := observed(0, 95), observed(10, 9)
			for i := range b.Metrics {
				b.Metrics[i].WindowStart = a.Metrics[i].WindowStart.Add(shift)
				b.Metrics[i].WindowEnd = a.Metrics[i].WindowEnd.Add(shift)
			}
			next := query(t, history.Options{}, a, b)[1]
			if !next.Complete || next.PeakReadBPS == nil || *next.PeakReadBPS != 9 || next.Delta != nil || !slices.Contains(next.VersionChanges, "TrafficWindowNotAdvanced") || next.ResolvedFindings != 0 {
				t.Errorf("non-advancing period produced trend: %+v", next)
			}
		})
	}
}

func TestHistoryRetainsRejectedContract(t *testing.T) {
	a, b := observed(0, 10), observed(1, 20)
	for i, s := range []*model.ClusterSnapshot{a, b} {
		m := &s.Metrics[0]
		m.Quality.Source = "clickhouse"
		m.QueryID = "target-io-v1"
		m.Quality.RawReference = "sha256:" + strings.Repeat([]string{"a", "b"}[i], 64)
		if _, why := model.ReconcileTraffic([]model.TargetMetrics{*m}, 1, s.CreatedAt); why == "" {
			t.Error("unverified target total accepted")
		}
	}
	next := query(t, history.Options{}, a, b)[1]
	if next.Delta != nil || next.Complete || !slices.Contains(next.VersionChanges, "TrafficContract") {
		t.Fatalf("lost rejected contract: %+v", next)
	}
}

func TestHistoryTracksPositionMeasurementContract(t *testing.T) {
	a, b := observed(0, 10), observed(1, 20)
	for _, s := range []*model.ClusterSnapshot{a, b} {
		for i := range s.Metrics {
			m := &s.Metrics[i]
			m.ChainID = "c"
			m.QueryID = model.TargetIOQuery
			m.SchemaVersion = "3fs-counters-v1"
			m.Aggregation = "counter_delta_per_second_sum"
			m.Quality.Source = "clickhouse"
			m.Quality.RawReference = "sha256:" + strings.Repeat("a", 64)
		}
	}
	for name, change := range map[string]func(*model.TargetMetrics){
		"instance set":   func(m *model.TargetMetrics) { m.Quality.RawReference = "sha256:" + strings.Repeat("b", 64) },
		"retired query":  func(m *model.TargetMetrics) { m.QueryID = "target-io-v1" },
		"position query": func(m *model.TargetMetrics) { m.QueryID = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			c := b.Clone()
			change(&c.Metrics[1])
			next := query(t, history.Options{}, a, c)[1]
			if next.Delta != nil || !slices.Contains(next.VersionChanges, "TrafficContract") {
				t.Fatal("contract change hidden by target aggregation", next.VersionChanges)
			}
		})
	}
}
