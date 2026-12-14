//go:build integration

package collector

import (
	"io"
	"log/slog"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
)

func TestMeterToAggregateMTLS(t *testing.T) {
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg := meterFixture(t)
	files, crt, key := collectorTLSFixture(t, t.TempDir())
	cfg.TLS, cfg.ClientCN = files, "unit"
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	root, node := sysFixture(t)
	serve := func(c config) (*service, *httptest.Server) {
		t.Helper()
		must(c.validate())
		s, err := c.newService(log, root)
		must(err)
		s.refresh(t.Context())
		srv := httptest.NewUnstartedServer(s)
		srv.TLS, err = files.load(true)
		must(err)
		srv.StartTLS()
		t.Cleanup(srv.Close)
		return s, srv
	}
	// Select a current aligned window with enough time to exercise transport
	// and withdrawal before either the sample or its measured capacity expires.
	now := time.Now().Unix()
	for cfg.Meter.Alignment < cfg.Meter.Window && now%int64(cfg.Meter.Alignment) > 10 {
		cfg.Meter.Alignment++
	}
	end := time.Unix(now-now%int64(cfg.Meter.Alignment), 0).UTC()
	installSamples(t, cfg.Meter.Directory, end)
	source, srv := serve(cfg)
	out := source.latest.Load()
	if !out.usable(time.Now(), time.Minute) || !out.oldest.Equal(end) {
		t.Fatal("no current counter report")
	}
	client, err := collectorClient(files)
	must(err)
	metrics, err := getJSON(t.Context(), client, srv.Listener.Addr().String(), "/metrics", 8192)
	must(err)
	if !strings.Contains(string(metrics), "threefsrf_collector_window_end_timestamp_seconds") || !strings.Contains(string(metrics), "threefsrf_collector_budget_expiry_timestamp_seconds") {
		t.Fatal(string(metrics))
	}
	if _, err := getJSON(t.Context(), client, srv.Listener.Addr().String(), "/v1/telemetry", 8192); err == nil {
		t.Fatal("meter exposed telemetry route")
	}
	nodeCfg := cfg
	nodeCfg.Meter, nodeCfg.Node = nil, &node
	_, nodeSrv := serve(nodeCfg)
	a := cfg
	a.Meter = nil
	a.Aggregate = &aggregateConfig{
		TLS: files, Gateways: []gateway{launchGateway(t, files, recordedAdmin{}, log)},
		Nodes:    []endpoint{{ID: "1", Address: nodeSrv.Listener.Addr().String()}},
		Recovery: &recoveryEndpoint{Address: srv.Listener.Addr().String(), TLS: files, Window: cfg.Meter.Window, Alignment: cfg.Meter.Alignment, MaxCapacityAge: cfg.Meter.MaxCapacityAge},
	}
	aggregate, remote := serve(a)
	p, err := telemetry.New(remote.URL+"/v1/telemetry", crt, crt, key)
	must(err)
	input := model.CollectInput{ClusterID: "lab"}
	check := func() {
		t.Helper()
		f, err := p.Collect(t.Context(), input)
		must(err)
		if !f.Complete || len(f.Recoveries) != 1 || len(f.Metrics) != 2 || !f.Metrics[0].WindowEnd.Equal(end) || *f.Metrics[0].ReadBPS != 30 ||
			*f.Recoveries[0].PendingSyncBytes != 10 || *f.Recoveries[0].NetworkProductionBPS != 20 || !f.Metrics[0].Quality.StaleAfter.Equal(out.expires) {
			t.Fatalf("lost measured evidence: %+v", f)
		}
	}
	check()
	denied := cfg
	denied.ClientCN = "other"
	_, rejected := serve(denied)
	if _, err := getJSON(t.Context(), client, rejected.Listener.Addr().String(), "/v1/recovery-counters", maxMeterFile); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatal("meter failed CN authorization", err)
	}
	write(t, cfg.Meter.Directory, strconv.FormatInt(end.Unix(), 10)+".json", "{}")
	source.refresh(t.Context())
	if _, err := getJSON(t.Context(), client, srv.Listener.Addr().String(), "/v1/recovery-counters", maxMeterFile); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatal("invalid sample left meter ready", err)
	}
	aggregate.refresh(t.Context())
	if _, err := p.Collect(t.Context(), input); err == nil {
		t.Fatal("aggregate served stale meter data")
	}
	installSamples(t, cfg.Meter.Directory, end)
	source.refresh(t.Context())
	aggregate.refresh(t.Context())
	check()
}
