package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestAuditMeterAndCHSpan(t *testing.T) {
	var meter struct {
		Start   time.Time `json:"windowStart"`
		End     time.Time `json:"windowEnd"`
		Targets []struct {
			ID          string `json:"id"`
			Read, Write struct {
				Start uint64 `json:"startBytes"`
				End   uint64 `json:"endBytes"`
			}
		} `json:"targets"`
	}
	raw, err := os.ReadFile("../../../deploy/collector/recovery-counters.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &meter); err != nil {
		t.Fatal(err)
	}
	x := meter.Targets[0]
	cfg := Config{DSN: "fixture", QueryMode: QueryUpstream, MaxTotalRows: 1024, ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{"tag": x.ID}, TagChains: map[string]string{"tag": "9"}, Window: meter.End.Sub(meter.Start), ExpectedInstanceHashes: map[string][]string{"tag": hashes("a")}, MaxGap: time.Minute}
	if err = cfg.validate(); err != nil {
		t.Fatal(err)
	}
	a := newCounters(cfg, meter.Start, meter.End)
	// All 54,000 bytes arrived in the last 60 s. The same counter is recorded each minute.
	for at := meter.Start; at.Before(meter.End); at = at.Add(time.Minute) {
		a.add(seriesKey{"tag", "a", "r"}, at, int64(x.Read.Start))
		a.add(seriesKey{"tag", "a", "w"}, at, int64(x.Write.Start))
	}
	partial := counterResult(t, a)
	if partial.Complete || len(partial.Missing) != 2 || partial.Metrics[0].ReadBPS != nil || partial.Metrics[0].WriteBPS != nil || !strings.Contains(partial.Missing[0].Reason, "common span 29m0s, start gap 0s, end gap 1m0s, byte error unknown") {
		t.Fatal(partial)
	}
	a.add(seriesKey{"tag", "a", "r"}, meter.End, int64(x.Read.End))
	a.add(seriesKey{"tag", "a", "w"}, meter.End, int64(x.Write.End))
	f := counterResult(t, a)
	if !f.Complete || len(f.Metrics) != 1 || !f.Metrics[0].Quality.StaleAfter.Equal(meter.End.Add(time.Minute)) {
		t.Fatal(f)
	}
	pos := f.Metrics[0]
	total := pos
	total.ChainID = ""
	total.QueryID = "3fsrf-recovery-counters-v1"
	total.Quality = model.DataQuality{}
	safe, zero := 100., 0.
	total.SafeReadBPS, total.SafeWriteBPS = &safe, &safe
	total.BackgroundRead, total.BackgroundWrite = &zero, &zero
	read, write := float64(x.Read.End-x.Read.Start)/cfg.Window.Seconds(), float64(x.Write.End-x.Write.Start)/cfg.Window.Seconds()
	if read != 30 || *pos.ReadBPS != read || *pos.WriteBPS != write {
		t.Fatal("last-minute traffic lost", pos)
	}
	for _, independent := range []bool{true, false} {
		total.ReadBPS, total.WriteBPS = nil, nil
		if independent {
			total.ReadBPS, total.WriteBPS = &read, &write
		}
		if err := total.BindObservation("telemetry", meter.End); err != nil {
			t.Fatal(err)
		}
		if _, why := model.ReconcileTraffic([]model.TargetMetrics{total, partial.Metrics[0]}, 1, meter.End); why == "" || partial.Metrics[0].Aligned(total) {
			t.Fatal("partial window reconciled")
		}
		derived, why := model.ReconcileTraffic([]model.TargetMetrics{total, pos}, 1, meter.End)
		if why != "" || *derived[0].ReadBPS != read || *derived[0].WriteBPS != write {
			t.Fatal(why, derived)
		}
		legacy := pos
		legacy.QueryID = "target-io-v1"
		legacy.Quality.RawReference = ""
		if _, why := model.ReconcileTraffic([]model.TargetMetrics{total, legacy}, 1, meter.End); why == "" || legacy.Aligned(total) || legacy.UsableAt(meter.End, model.DefaultPolicy("lab")) {
			t.Error("legacy measurements silently promoted")
		}
	}
}

func TestAuditInstanceDisappears(t *testing.T) {
	start := time.Unix(1800000000, 0)
	cfg := Config{DSN: "fixture", QueryMode: QueryUpstream, MaxTotalRows: 1024, ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{"tag": "101"}, TagChains: map[string]string{"tag": "9"}, Window: 30 * time.Minute, MaxGap: time.Minute}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	var previous string
	for window, test := range []struct {
		seen, expected []string
		complete       bool
	}{
		{[]string{"a", "b"}, hashes("a", "b"), true},
		{[]string{"a"}, hashes("a", "b"), false},
		{[]string{"a", "c"}, hashes("a", "b"), false},
		{[]string{"a", "b", "c"}, hashes("a", "b"), false},
		{[]string{"a"}, hashes("a"), true},
		{[]string{"a"}, nil, false},
	} {
		cfg.ExpectedInstanceHashes = nil
		if test.expected != nil {
			cfg.ExpectedInstanceHashes = map[string][]string{"tag": test.expected}
		}
		at := start.Add(time.Duration(window) * cfg.Window)
		a := newCounters(cfg, at, at.Add(cfg.Window))
		for _, instance := range test.seen {
			for _, metric := range []string{"r", "w"} {
				for i := 0; i <= 30; i++ {
					a.add(seriesKey{"tag", instance, metric}, at.Add(time.Duration(i)*time.Minute), int64((window*30+i)*60))
				}
			}
		}
		f := counterResult(t, a)
		m := f.Metrics[0]
		if test.complete {
			if !f.Complete || !m.Quality.Complete || !m.ClickHouseCounter() || *m.ReadBPS != float64(len(test.seen)) || *m.WriteBPS != *m.ReadBPS || f.Paths[0].State != "Healthy" || m.Quality.RawReference == previous {
				t.Fatal(window, f)
			}
			previous = m.Quality.RawReference
		} else {
			if f.Complete || m.Quality.Complete || m.ReadBPS != nil || m.WriteBPS != nil || len(f.Missing) != 2 || f.Missing[0].Reason == model.MissingTagReason || f.Paths[0].State != "Degraded" {
				t.Fatal(window, f)
			}
			if test.expected == nil {
				if m.Quality.RawReference != "" || !strings.Contains(m.Quality.Limitation, "unverified instance inventory") {
					t.Fatal(m)
				}
			} else if m.Quality.RawReference != previous {
				t.Fatal("observations changed expected revision")
			}
		}
	}
}

func TestInventoryVersionAndSharding(t *testing.T) {
	good := hashes("a", "b")
	raw := func(hash string) []byte {
		return []byte(fmt.Sprintf(`{"readMetric":"r","writeMetric":"w","maxTotalRows":1024,"targetAliases":{"tag":"a"},"expectedInstanceHashes":%s}`, hash))
	}
	for _, bad := range []string{`{}`, `{"other":[]}`, `{"tag":[]}`, `{"tag":null}`, `{"tag":["0"]}`, fmt.Sprintf(`{"tag":[%q]}`, strings.ToUpper(good[0])), fmt.Sprintf(`{"tag":[%q,%q]}`, good[1], good[0]), fmt.Sprintf(`{"tag":[%q,%q]}`, good[1], good[1])} {
		if _, _, err := SplitConfig(t.Context(), raw(bad)); err == nil {
			t.Errorf("accepted malformed inventory %s", bad)
		}
	}
	root, shards, err := SplitConfig(t.Context(), raw(fmt.Sprintf(`{"tag":[%q,%q]}`, good[0], good[1])))
	if err != nil || strings.Contains(string(root), "expectedInstanceHashes") {
		t.Fatal(err)
	}
	cfg, err := LoadConfigWithShards(t.Context(), root, "fixture", func(_ context.Context, name string) ([]byte, error) { return shards[name], nil })
	if err != nil || !slices.Equal(cfg.ExpectedInstanceHashes["tag"], good) {
		t.Fatal(cfg, err)
	}
	qs, err := cfg.batches()
	if err != nil {
		t.Fatal(err)
	}
	rev, err := cfg.inventoryRevision(t.Context(), qs)
	if err != nil {
		t.Fatal(err)
	}
	cfg.TagChains["tag"] = "c"
	other, err := cfg.inventoryRevision(t.Context(), qs)
	if err != nil || rev == other {
		t.Fatal("chain rebinding did not change revision", err)
	}
}
