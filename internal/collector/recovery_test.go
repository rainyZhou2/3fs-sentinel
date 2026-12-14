package collector

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
)

func recoveryFixture(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../deploy/collector/recovery-counters.json")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
func TestCounterReport(t *testing.T) {
	raw := recoveryFixture(t)
	endpoint := recoveryEndpoint{Window: 1800, Alignment: 60, MaxCapacityAge: 86400}
	read := func(value string) (observations, error) {
		return endpoint.convert([]byte(value), "lab", adminData().Capabilities.TopologyFingerprint, observed, time.Minute)
	}
	measured, err := read(raw)
	if err != nil {
		t.Fatal(err)
	}
	root, n := sysFixture(t)
	node, err := (&sampler{root: root, node: n, cluster: "lab"}).read(t.Context(), observed)
	if err != nil {
		t.Fatal(err)
	}
	var history progressHistory
	for _, session := range []*progressHistory{&history, &history, new(progressHistory)} {
		result, err := session.combine("lab", adminData(), []nodeReport{node}, measured, observed, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if result.usable(observed.Add(30*time.Second), time.Minute) || !result.usable(observed.Add(29*time.Second), time.Minute) {
			t.Fatal("ignored safe capacity expiry")
		}
		var report telemetry.Report
		if err := decode(result.data, &report); err != nil {
			t.Fatal(err)
		}
		_, f, err := report.Encode(observed)
		if err != nil || !f.Complete || len(f.Recoveries) != 1 || len(f.Metrics) != 2 || f.Paths[0].State != "Unknown" {
			t.Fatal(f, err)
		}
		r := f.Recoveries[0]
		if *r.PendingSyncBytes != 10 || *r.NetworkProductionBPS != 20 || r.NetworkCapacityBPS.Lower != 100 || *f.Metrics[0].ReadBPS != 30 || *f.Metrics[1].BackgroundWrite != 1 || *f.Metrics[1].WriteBPS != 0 || !f.Metrics[0].Quality.StaleAfter.Equal(result.expires) {
			t.Fatal(f)
		}
	}
	for _, bad := range [][2]string{
		{`"v1"`, `"v2"`}, {`"lab"`, `"other"`}, {`"v1"`, `"v1","dataPathHealthy":true`}, {`"v1"`, `"v1","topologyFingerprint":"bogus"`},
		{"18446744073709551605", "18446744073709551616"}, {"18446744073709551605", "null"},
		{"18446744073709551615", "1"}, {`"startBytes": 18446744073709515615`, `"startBytes": null`},
		{`"endEpoch": "net1"`, `"endEpoch": "net2"`}, {`"endBytes": 54010`, `"endBytes": 1`},
		{"07:30:00", "07:30:01"}, {"08:00:30", "08:00:00"}, {"07:00:00", "08:00:02"},
		{`"safeCapacityBps": 100`, `"safeCapacityBps": -1`}, {`"safeReadBps": 100`, `"safeReadBps": null`},
		{`"id": "102"`, `"id": "101"`}, {`"networkPathId": "p"`, `"networkPathId": "unmeasured"`},
	} {
		if _, err := read(strings.Replace(raw, bad[0], bad[1], 1)); err == nil {
			t.Error("accepted", bad)
		}
	}
	endpoint.MaxCapacityAge = 3600
	if _, err := read(raw); err == nil {
		t.Fatal("capacity older than local max age")
	}
}

func TestRecoveryEndpointConfig(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/collector/aggregate-live.json")
	if err != nil {
		t.Fatal(err)
	}
	var c config
	if err := decode(raw, &c); err != nil {
		t.Fatal(err)
	}
	c.Aggregate.Probe.Mode = "buffered"
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	endpoint := *c.Aggregate.Recovery
	for _, mutate := range []func(*recoveryEndpoint){
		func(e *recoveryEndpoint) { e.Address = "http://invalid/path" },
		func(e *recoveryEndpoint) { e.MaxCapacityAge = 0 },
		func(e *recoveryEndpoint) { e.Window = 0 },
		func(e *recoveryEndpoint) { e.Alignment = 0 },
		func(e *recoveryEndpoint) { e.TLS.Key = "" },
	} {
		bad := endpoint
		mutate(&bad)
		c.Aggregate.Recovery = &bad
		if err := c.validate(); err == nil {
			t.Error("accepted", bad)
		}
	}
	c.Aggregate.Recovery = &endpoint
	c.Aggregate.RecoveryFile = "/run/measurements"
	if err := c.validate(); err == nil {
		t.Fatal("ambiguous sources accepted")
	}
}

func TestMeasuredBudgetExpiryAndReplay(t *testing.T) {
	a := adminData()
	root, n := sysFixture(t)
	node, err := (&sampler{root: root, node: n, cluster: "lab"}).read(t.Context(), observed)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := recoveryEndpoint{Window: 1800, Alignment: 60, MaxCapacityAge: 86400}
	measured, err := endpoint.convert([]byte(recoveryFixture(t)), "lab", a.Capabilities.TopologyFingerprint, observed, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	out, err := new(progressHistory).combine("lab", a, []nodeReport{node}, measured, observed, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var v telemetry.Report
	if err := decode(out.data, &v); err != nil {
		t.Fatal(err)
	}
	_, f, err := v.Encode(observed)
	if err != nil {
		t.Fatal(err)
	}
	quality := model.DataQuality{ObservedAt: observed, Complete: true, MappingVersion: model.StateMappingV1}
	a.Chains[0].Quality = quality
	for i := range a.Targets {
		a.Targets[i].Quality = quality
	}
	for _, seconds := range []int{0, 29, 30} {
		at := observed.Add(time.Duration(seconds) * time.Second)
		s := &model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "lab", ObservedAt: observed, CreatedAt: at, ConfigVersion: "17", Nodes: a.Nodes, Targets: a.Targets, Chains: a.Chains, Metrics: f.Metrics, Recoveries: f.Recoveries}
		g, err := graph.Build(s)
		if err != nil {
			t.Fatal(err)
		}
		results, err := (recovery.Analyzer{}).Analyze(t.Context(), g, model.DefaultPolicy("lab"), s.Recoveries)
		if err != nil || len(results) != 1 {
			t.Fatal(results, err)
		}
		got := results[0]
		if got.RecoverySeconds.Known != (seconds < 30) || seconds < 30 && (got.EffectiveBandwidth.Lower != 50 || got.RecoverySeconds.Upper != .20) {
			t.Fatalf("replay +%ds: %+v", seconds, got)
		}
	}
	if _, _, err := v.Encode(observed.Add(time.Minute)); err == nil {
		t.Fatal("expired capacity imported after transport delay")
	}
}
