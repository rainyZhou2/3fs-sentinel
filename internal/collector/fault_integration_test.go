//go:build integration

package collector

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/command"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/lab"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

type incidentAdmin struct{ state atomic.Value }

func (a *incidentAdmin) Run(_ context.Context, name, table, _ string, w io.Writer) (command.Result, error) {
	if table != "" {
		name = "by-table"
	}
	raw, err := os.ReadFile("../provider/admin/testdata/" + name + ".txt")
	if err != nil {
		return command.Result{}, err
	}
	state := a.state.Load().(string)
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	switch name {
	case "list-nodes":
		lines = append(lines, strings.NewReplacer("2   STORAGE", "3   STORAGE", "host2", "host3").Replace(lines[2]))
	case "list-targets":
		lines = append(lines, strings.NewReplacer("102", "103", "    2       0", "    3       0").Replace(lines[2]))
		lines[2] = strings.NewReplacer("TAIL", "MID ", "SERVING", state).Replace(lines[2])
	case "list-chain-tables":
		lines[1] = strings.Replace(lines[1], "2             fixture", "3             fixture", 1)
	case "list-chains", "by-table":
		lines[0] += "                 Target"
		lines[1] = strings.Replace(lines[1], "102(SERVING", "102("+state, 1) + "  103(SERVING-UPTODATE)"
	}
	result := command.Result{CommandID: name, StartedAt: time.Now()}
	w.(interface{ SetCommandMetadata(string, time.Time) }).SetCommandMetadata(name, result.StartedAt)
	_, err = io.WriteString(w, strings.Join(lines, "\n")+"\n")
	return result, err
}

type recordedTraffic struct{ model.Fragment }

func (r recordedTraffic) Name() string { return r.Source }
func (r recordedTraffic) Capabilities(context.Context) (model.CapabilitySet, error) {
	return r.Fragment.Capabilities, nil
}
func (r recordedTraffic) Collect(ctx context.Context, _ model.CollectInput) (model.Fragment, error) {
	return r.Fragment, ctx.Err()
}

func TestStoppedNodeEvidence(t *testing.T) {
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	files, crt, key := collectorTLSFixture(t, dir)
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	admin := &incidentAdmin{}
	gw := launchGateway(t, files, admin, log)
	serve := func(s *service) *httptest.Server {
		server := httptest.NewUnstartedServer(s)
		var err error
		server.TLS, err = files.load(true)
		must(err)
		server.StartTLS()
		t.Cleanup(server.Close)
		return server
	}
	root, node := sysFixture(t)
	cfg := config{Version: "v1", Cluster: "lab", TLS: files, Listen: "127.0.0.1:9461", ClientCN: "unit", Interval: 5, Timeout: 10, MaxAge: 60}
	agg := &aggregateConfig{TLS: files, Gateways: []gateway{gw}, RecoveryFile: dir + "/measurements.json"}
	var sources []*service
	startNode := func(id string) *httptest.Server {
		n := node
		n.Devices = append([]deviceConfig(nil), node.Devices...)
		n.Node.ID, n.Node.Rack = id, "rack"+id
		n.Devices[0].ID, n.Devices[1].ID = "disk"+id, "port"+id
		c := cfg
		c.Node, c.Aggregate = &n, nil
		must(c.validate())
		source, err := c.newService(log, root)
		must(err)
		source.refresh(t.Context())
		sources = append(sources, source)
		return serve(source)
	}
	var stop *httptest.Server
	for _, id := range []string{"1", "2", "3"} {
		n := startNode(id)
		agg.Nodes = append(agg.Nodes, endpoint{ID: id, Address: n.Listener.Addr().String()})
		if id == "2" {
			stop = n
		}
	}
	cfg.Aggregate = agg
	must(cfg.validate())
	a, err := cfg.aggregator()
	must(err)
	svc := &service{clientCN: "unit", logger: log, path: "/v1/telemetry", timeout: 10 * time.Second, age: time.Minute, collect: a.collect}
	remote, err := telemetry.New(serve(svc).URL+"/v1/telemetry", crt, crt, key)
	must(err)
	p := model.DefaultPolicy(cfg.Cluster)
	p.BaselineWindow = 10 * time.Millisecond
	capture := func(state string) *graph.Graph {
		t.Helper()
		admin.state.Store(state)
		for _, source := range sources {
			source.refresh(t.Context())
		}
		now := time.Now().UTC()
		ch := model.Fragment{Source: "clickhouse", ObservedAt: now, Complete: true}
		feed := recoveryFeed{Version: "v1", Cluster: cfg.Cluster, Observed: now, Progress: []telemetry.Progress{}}
		zero, safe, read := 0., 100., 10.
		if state == "OFFLINE" {
			read = 15
		}
		if state == "SYNCING" {
			pending := uint64(100)
			feed.Progress = []telemetry.Progress{{ID: "restore", Source: "101", Destination: "102", ChainID: "9", ChainVersion: "6", Path: "path", Total: &pending, Completed: new(uint64)}}
			feed.Budgets = []telemetry.PathBudget{{ID: "path", Targets: []string{"101", "102"}, Start: now.Add(-p.BaselineWindow), End: now, Production: &zero, Capacity: &safe}}
		}
		for _, target := range []string{"101", "102", "103"} {
			row := model.TargetMetrics{TargetID: target, WindowStart: now.Add(-p.BaselineWindow), WindowEnd: now, SchemaVersion: "3fs-counters-v1", Aggregation: "counter_delta_per_second_sum"}
			m := row
			m.ChainID, m.QueryID = "9", model.TargetIOQuery
			m.Quality = model.DataQuality{Source: ch.Source, ObservedAt: now, Complete: true, RawReference: "sha256:" + strings.Repeat("c", 64)}
			m.ReadBPS, m.WriteBPS = &read, &zero
			if target == "102" && state == "OFFLINE" {
				m.ReadBPS, m.WriteBPS = nil, nil
				ch.Complete, m.Quality.Complete = false, false
				for _, field := range []string{"read", "write"} {
					ch.Missing = append(ch.Missing, model.MissingData{Source: ch.Source, Resource: target, Field: field, Reason: model.MissingTagReason, ObservedAt: now})
				}
			} else {
				row.SafeReadBPS, row.SafeWriteBPS, row.BackgroundRead, row.BackgroundWrite = &safe, &safe, &zero, &zero
				feed.Metrics = append(feed.Metrics, row)
			}
			ch.Metrics = append(ch.Metrics, m)
		}
		data, err := json.Marshal(feed)
		must(err)
		must(os.WriteFile(agg.RecoveryFile, data, 0600))
		svc.refresh(t.Context())
		if !svc.latest.Load().usable(time.Now(), svc.age) {
			t.Fatal("no aggregate publication", state)
		}
		s, err := (snapshot.Builder{Providers: []provider.Provider{remote, a.provider, recordedTraffic{ch}}}).Build(t.Context(), cfg.Cluster)
		must(err)
		path := t.TempDir() + "/capture"
		_, err = artifact.WriteSnapshot(path, s)
		must(err)
		s, _, err = artifact.ReadSnapshot(path, artifact.DefaultLimits())
		must(err)
		g, err := graph.Build(s)
		must(err)
		return g
	}

	base := capture("SERVING")
	if !base.Snapshot().Quality.Complete {
		t.Fatal(base.Snapshot().MissingData)
	}
	stop.Close()
	event := time.Now().UTC()
	// The entire measurement window must be strictly post-event.
	select {
	case <-time.After(p.BaselineWindow):
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	post := capture("OFFLINE")
	s := post.Snapshot()
	if s.Quality.Complete || len(s.MissingData) != 4 || svc.latest.Load().missingNodes != 1 || base.SamePlacement(post) {
		t.Fatalf("partial artifact: %+v", s.MissingData)
	}
	for _, id := range []string{"101", "103"} {
		m, ok := post.MetricsForTarget(id)
		if !ok || m.SafeReadBPS == nil || *m.SafeReadBPS != 100 || *m.ReadBPS != 15 {
			t.Fatalf("missing survivor budget: %v", m)
		}
	}
	if d, _ := post.Target("102"); d.PhysicalDevice != "" {
		t.Fatal("previous device mapping reused")
	}
	must(lab.CheckFaultTraffic(t.Context(), post, p))
	result, err := calibration.Compare(t.Context(), base, post, p, "Node", "2", event)
	must(err)
	if len(result.Limitations) != 0 || len(result.Models) != 2 {
		t.Fatal(result)
	}
	for _, m := range result.Models {
		if m.Compared != 2 || m.MAE == nil || *m.MAE != 0 {
			t.Fatal(m)
		}
	}
	// Restart the node on a fresh loopback endpoint. No historical exemptions
	// apply to a recovery or a completed rejoin.
	agg.Nodes[1].Address = startNode("2").Listener.Addr().String()
	during := capture("SYNCING")
	if !during.Snapshot().Quality.Complete || !base.SamePlacement(during) || len(during.Snapshot().Recoveries) != 1 {
		t.Fatal(during.Snapshot().MissingData)
	}
	estimates, err := (recovery.Analyzer{}).Analyze(t.Context(), during, p, during.Snapshot().Recoveries)
	must(err)
	if len(estimates) != 1 || !estimates[0].RecoverySeconds.Known {
		t.Fatal(estimates)
	}
	rejoined := capture("SERVING")
	if !rejoined.Snapshot().Quality.Complete || !base.SamePlacement(rejoined) || svc.latest.Load().missingNodes != 0 || len(rejoined.Snapshot().Recoveries) != 0 {
		t.Fatal(rejoined.Snapshot().MissingData)
	}
	must(lab.CheckFaultTraffic(t.Context(), rejoined, p))
}
