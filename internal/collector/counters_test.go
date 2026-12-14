package collector

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestNativeSyncGauge(t *testing.T) {
	a := adminData()
	row := counterRow{at: observed, instance: "TargetId(101)-ChainVersion(6)", host: "storage-a", value: 7}
	stale := row
	stale.at = observed.Add(-time.Second)
	stale.value = 11
	gauge, err := matchCounters(a, []counterRow{row, stale}, observed, time.Minute)
	if err != nil || gauge.sources != 1 || gauge.remaining != 7 {
		t.Fatal(gauge, err)
	}
	for _, bad := range []counterRow{
		row,
		{at: observed.Add(time.Minute), value: 1, instance: row.instance},
		{at: observed.Add(-time.Hour), value: 1, instance: row.instance},
		{at: observed.Add(-time.Second), value: 1, instance: row.instance, host: "storage-b"},
		{at: observed.Add(-time.Second), value: -1, instance: row.instance, host: row.host},
	} {
		if _, err := matchCounters(a, []counterRow{row, bad}, observed, time.Minute); err == nil {
			t.Error(bad)
		}
	}
	for _, instance := range []string{"TargetId(101)-ChainVersion(7)", "101-6", "TargetId(102)-ChainVersion(6)"} {
		other := row
		other.instance = instance
		g, err := matchCounters(a, []counterRow{other}, observed, time.Minute)
		if err != nil || g.sources != 0 || strings.Contains(g.metrics(observed, time.Minute), "remaining_chunk_operations") {
			t.Fatal(g, err)
		}
	}
	a.Chains = append(a.Chains, model.Chain{ID: "10", Version: "6", OrderedTargetIDs: []string{"101", "102"}})
	g, err := matchCounters(a, []counterRow{row}, observed, time.Minute)
	if err != nil || g.sources != 0 {
		t.Fatal("ambiguous", g, err)
	}
	a = adminData()
	rows := []counterRow{}
	for _, id := range []string{"103", "104", "105"} {
		a.Targets = append(a.Targets, model.Target{ID: id, State: model.Serving})
		a.Chains[0].OrderedTargetIDs = append(a.Chains[0].OrderedTargetIDs, id)
		rows = append(rows, counterRow{at: observed, instance: "TargetId(" + id + ")-ChainVersion(6)", value: math.MaxInt64})
	}
	if _, err := matchCounters(a, rows, observed, time.Minute); err == nil {
		t.Fatal("overflow")
	}
	if strings.Contains(gauge.metrics(observed.Add(time.Hour), time.Minute), "remaining_chunk_operations") {
		t.Fatal("stale gauge")
	}
}
