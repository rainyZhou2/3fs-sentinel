package httpserver

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func testConsole(t *testing.T, age time.Duration) (Config, string) {
	t.Helper()
	now := time.Now().UTC().Add(-age)
	q := model.DataQuality{ObservedAt: now, StaleAfter: now.Add(time.Minute), Complete: true, MappingVersion: model.StateMappingV1}
	snap := &model.ClusterSnapshot{
		APIVersion: model.SnapshotAPIVersion, ObservedAt: now, CreatedAt: now, ClusterID: "east", ConfigVersion: "2", Quality: q,
		Capabilities: model.CapabilitySet{ConfigVersion: "2", ChainVersionCapture: true},
		Nodes:        []model.ServiceNode{{ID: "second", Role: "Storage", Rack: "r2", Status: "HEARTBEAT_CONNECTED", ConfigVersion: "2", Quality: q}, {ID: "first", Role: "Storage", Rack: "r1", Status: "HEARTBEAT_CONNECTED", ConfigVersion: "2", Quality: q}},
		Targets:      []model.Target{{ID: "a", NodeID: "first", State: model.Serving, RawPublicState: "SERVING", PhysicalDevice: "d1", Quality: q}, {ID: "b", NodeID: "second", State: model.Syncing, RawPublicState: "SYNCING", PhysicalDevice: "d2", Quality: q}},
		Chains:       []model.Chain{{ID: "chain", Version: "3", OrderedTargetIDs: []string{"b", "a"}, Quality: q}},
		ChainTables:  []model.ChainTable{{ID: "table", Version: "9", ChainIDs: []string{"chain"}, Quality: q}},
		Recoveries:   []model.RecoveryTask{{ID: "copy", SourceTargetID: "a", DestinationTargetID: "b"}},
		Paths:        []model.PathHealth{{Path: "ManagementPath", State: "Healthy", ObservedAt: now, Quality: q}},
	}
	store := artifact.Store{Root: t.TempDir()}
	m, err := store.PutSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	return Config{Store: store, ExportEnabled: true, TokenHash: sha256.Sum256([]byte("unit")), LatestSnapshot: func(ctx context.Context, id string) (CaptureStatus, error) {
		if id == "missing" {
			return CaptureStatus{}, errors.New("private details")
		}
		return CaptureStatus{Hash: m.ContentHash, Complete: true, ConfigVersion: "2"}, ctx.Err()
	}}, m.ContentHash
}

func consoleGet(t *testing.T, h http.Handler, path, token string, status int) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest("GET", path, nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status || strings.Contains(w.Body.String(), "private details") {
		t.Fatalf("GET %s: expected %d, got %d %s", path, status, w.Code, w.Body.String())
	}
	return w
}

func TestConsoleAccess(t *testing.T) {
	c, _ := testConsole(t, 0)
	h := New(c).Handler()
	const path = "/api/v1/overview?cluster=east"
	consoleGet(t, h, path, "", 401)
	consoleGet(t, h, path, "other", 403)
	for _, file := range []string{"", "console.js", "console.css"} {
		w := consoleGet(t, h, "/console/"+file, "", 200)
		if w.Header().Get("Cache-Control") != "no-store" || !strings.Contains(w.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'") || strings.Contains(w.Body.String(), "localStorage") || strings.Contains(w.Body.String(), "innerHTML") {
			t.Error("unsafe asset", file)
		}
	}
	c.ExportEnabled = false
	for _, route := range []string{path, "/console/", "/api/v1/nodes", "/api/v1/simulate"} {
		consoleGet(t, New(c).Handler(), route, "unit", 404)
	}
}

func TestConsoleQueries(t *testing.T) {
	c, hash := testConsole(t, 0)
	h := New(c).Handler()
	for _, tc := range []struct{ route, filter, want string }{
		{"overview", "", `"atRiskChains":1`}, {"overview", "", `"positions":1`}, {"overview", "", `"usablePositions":0`}, {"overview", "", `"syncing":1`}, {"overview", "", `"path":"ManagementPath"`},
		{"nodes", "&limit=1&offset=1", `"id":"second"`}, {"nodes", "&q=fir", `"total":1`}, {"targets", "&node=first", `"id":"a"`}, {"targets", "&state=Syncing", `"id":"b"`},
		{"tables", "", `"chains":1`}, {"chains", "&table=table@9", `"orderedTargetIds":["b","a"]`}, {"chains", "&target=b", `"id":"chain"`}, {"chains", "&q=zzz", `"items":[]`},
		{"risks", "&severity=critical&chain=chain", `"reason":"ServingReplicaReduced"`}, {"risks", "&severity=warning", `"reason":"RecoveryInProgress"`},
		{"recoveries", "", `"known":false`}, {"simulate", "&action=FailNode&id=first", `"affectedChains":1`}, {"simulate", "&action=EvaluateMaintenance&id=first", `"feasibleByModel":false`},
		{"targets", "&state=Serving", `"id":"a"`},
	} {
		t.Run(tc.route+tc.filter, func(t *testing.T) {
			w := consoleGet(t, h, "/api/v1/"+tc.route+"?cluster=east&hash="+hash+tc.filter, "unit", 200)
			body := w.Body.String()
			if !json.Valid(w.Body.Bytes()) || !strings.Contains(body, tc.want) || !strings.Contains(body, hash) || w.Header().Get("X-3fsrf-Stale") != "false" || w.Header().Get("Cache-Control") != "no-store" {
				t.Error(body)
			}
		})
	}
}

func TestConsoleInputAndIntegrity(t *testing.T) {
	c, hash := testConsole(t, 0)
	h := New(c).Handler()
	for _, path := range []string{"overview", "overview?cluster=east&hash=bad", "overview?cluster=east&foo=bad", "overview?cluster=east&cluster=east", "overview?cluster=%FF", "nodes?cluster=east", "targets?cluster=east&state=invalid&hash=" + hash, "nodes?cluster=east&limit=0&hash=" + hash, "nodes?cluster=east&limit=101&hash=" + hash, "nodes?cluster=east&offset=-1&hash=" + hash, "simulate?cluster=east&action=Execute&id=first&hash=" + hash} {
		consoleGet(t, h, "/api/v1/"+path, "unit", 400)
	}
	consoleGet(t, h, "/api/v1/overview?cluster=missing", "unit", 404)
	consoleGet(t, h, "/api/v1/nodes?cluster=west&hash="+hash, "unit", 404)
	consoleGet(t, h, "/api/v1/simulate?cluster=east&action=FailNode&id=bad&hash="+hash, "unit", 422)
	consoleGet(t, h, "/api/v1/overview?cluster=east", "unit", 200)
	p, err := c.Store.Path(hash)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(p, "targets.jsonl")
	if err = os.Chmod(name, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(name, []byte("{}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	consoleGet(t, h, "/api/v1/nodes?cluster=east&hash="+hash, "unit", 404)
}

func TestConsoleStaleAndDegraded(t *testing.T) {
	c, hash := testConsole(t, time.Hour)
	h := New(c).Handler()
	w := consoleGet(t, h, "/api/v1/overview?cluster=east", "unit", 200)
	if w.Header().Get("X-3fsrf-Stale") != "true" || !strings.Contains(w.Body.String(), `"stale":true`) {
		t.Error(w.Body)
	}
	consoleGet(t, h, "/api/v1/simulate?cluster=east&hash="+hash+"&action=FailNode&id=first", "unit", 409)
	c, hash = testConsole(t, 0)
	c.LatestSnapshot = func(context.Context, string) (CaptureStatus, error) {
		return CaptureStatus{Hash: hash, Complete: false, ConfigVersion: "2"}, nil
	}
	consoleGet(t, New(c).Handler(), "/api/v1/simulate?cluster=east&hash="+hash+"&action=FailNode&id=first", "unit", 409)
}

func TestConsoleSharesWorkerLimit(t *testing.T) {
	c, _ := testConsole(t, 0)
	s := New(c)
	for range cap(s.workers) {
		s.workers <- struct{}{}
	}
	consoleGet(t, s.Handler(), "/api/v1/overview?cluster=east", "unit", 429)
}

func TestPolicyChangesDuringSimulation(t *testing.T) {
	c, hash := testConsole(t, 0)
	p := model.DefaultPolicy("east")
	p.Name = "observed"
	p.Guardrails.MinServingTargetsPerChain = 1
	current := CaptureStatus{Hash: hash, Complete: true, ConfigVersion: "2", Policy: &p}
	next := p
	next.Name = "next"
	calls := 0
	c.LatestSnapshot = func(ctx context.Context, id string) (CaptureStatus, error) {
		calls++
		if calls == 4 {
			current.Policy = &next
		}
		return current, nil
	}
	h := New(c).Handler()
	w := consoleGet(t, h, "/api/v1/overview?cluster=east", "unit", 200)
	if !strings.Contains(w.Body.String(), `"policy":"observed"`) || strings.Contains(w.Body.String(), "ServingReplicaReduced") {
		t.Fatal(w.Body)
	}
	consoleGet(t, h, "/api/v1/risks?cluster=east&hash="+hash+"&policyHash="+hash, "unit", 409)
	consoleGet(t, h, "/api/v1/simulate?cluster=east&hash="+hash+"&action=EvaluateMaintenance&id=first", "unit", 409)
}

func TestConsoleExactIDAndRecoveryBytes(t *testing.T) {
	c, hash := testConsole(t, 0)
	snap, _, err := c.Store.GetSnapshot(hash, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	extra := snap.Targets[0]
	extra.ID = "ab"
	snap.Targets = append(snap.Targets, extra)
	large := ^uint64(0)
	snap.Recoveries[0].PendingSyncBytes = &large
	m, err := c.Store.PutSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	h := New(c).Handler()
	q := "?cluster=east&hash=" + m.ContentHash
	w := consoleGet(t, h, "/api/v1/targets"+q+"&id=a", "unit", 200)
	if !strings.Contains(w.Body.String(), `"total":1`) || !strings.Contains(w.Body.String(), `"current":false`) {
		t.Fatal(w.Body)
	}
	w = consoleGet(t, h, "/api/v1/recoveries"+q, "unit", 200)
	if !strings.Contains(w.Body.String(), `"pendingBytes":"18446744073709551615"`) {
		t.Fatal(w.Body)
	}
}

func TestConsoleCancellationAndCredentialConflict(t *testing.T) {
	c, _ := testConsole(t, 0)
	h := New(c).Handler()
	r := httptest.NewRequest("GET", "/api/v1/overview?cluster=east", nil)
	r.Header.Add("Authorization", "Bearer unit")
	r.Header.Add("Authorization", "Bearer other")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 401 {
		t.Fatal(w.Code)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r.Header.Set("Authorization", "Bearer unit")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r.WithContext(ctx))
	if w.Code != 504 || !strings.Contains(w.Body.String(), "query_timeout") {
		t.Fatal(w.Body)
	}
}

func TestConsoleUnconfirmedVersion(t *testing.T) {
	c, hash := testConsole(t, 0)
	snap, _, err := c.Store.GetSnapshot(hash, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	snap.ConfigVersion = "unknown"
	snap.Capabilities.ChainVersionCapture = false
	m, err := c.Store.PutSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	c.LatestSnapshot = func(context.Context, string) (CaptureStatus, error) {
		return CaptureStatus{Hash: m.ContentHash, Complete: true, ConfigVersion: "unknown"}, nil
	}
	consoleGet(t, New(c).Handler(), "/api/v1/simulate?cluster=east&hash="+m.ContentHash+"&action=FailNode&id=first", "unit", 409)
}

func TestConsolePathFreshnessAndRecoveryDegradation(t *testing.T) {
	c, hash := testConsole(t, 0)
	snap, _, err := c.Store.GetSnapshot(hash, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	snap.Paths[0].ObservedAt = snap.CreatedAt.Add(-time.Hour)
	for _, id := range []string{"b", "c", "d", "e"} {
		task := snap.Recoveries[0]
		task.ID = id
		snap.Recoveries = append(snap.Recoveries, task)
	}
	m, err := c.Store.PutSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	q := "?cluster=east&hash=" + m.ContentHash
	h := New(c).Handler()
	w := consoleGet(t, h, "/api/v1/recoveries"+q+"&limit=1", "unit", 200)
	if !strings.Contains(w.Body.String(), `"total":5`) || !strings.Contains(w.Body.String(), `"unavailable"`) || strings.Contains(w.Body.String(), `"estimate"`) {
		t.Fatal(w.Body)
	}
	w = consoleGet(t, h, "/api/v1/overview"+q, "unit", 200)
	if !strings.Contains(w.Body.String(), `"usableAtCapture":false`) {
		t.Fatal("stale path presented as usable")
	}
}

func TestTransientPolicyRead(t *testing.T) {
	c, _ := testConsole(t, 0)
	c.LatestSnapshot = func(context.Context, string) (CaptureStatus, error) {
		return CaptureStatus{}, ErrObservationUnavailable
	}
	h := New(c).Handler()
	for _, p := range []string{"/capabilities", "/snapshot/summary", "/snapshot/export", "/api/v1/overview"} {
		consoleGet(t, h, p+"?cluster=east", "unit", 503)
	}
}

func TestBatchSimulationAndRejoinQueries(t *testing.T) {
	c, hash := testConsole(t, 0)
	c.Rejoin = func(_ context.Context, name, uid, h string) (any, error) {
		if name != "first" || uid != "p" || h != hash {
			return nil, errors.New("unexpected plan")
		}
		return map[string]bool{"rejoined": true}, nil
	}
	h := New(c).Handler()
	path := "/api/v1/simulate?cluster=east&hash=" + hash
	body := consoleGet(t, h, path+"&action=EvaluateMaintenanceBatch&id=first&secondary=second", "unit", 200)
	if !strings.Contains(body.Body.String(), "secondaryProjection") {
		t.Fatal(body.Body.String())
	}
	for _, filter := range []string{"&action=EvaluateMaintenanceBatch&id=first,first", "&action=EvaluateMaintenanceBatch&id=first&secondary=first", "&action=FailNode&id=first&secondary=second"} {
		consoleGet(t, h, path+filter, "unit", 400)
	}
	endpoint := "/api/v1/plans/first/rejoin?uid=p&hash=" + hash
	consoleGet(t, h, endpoint, "", 401)
	consoleGet(t, h, endpoint+"&uid=x", "unit", 400)
	consoleGet(t, h, strings.Replace(endpoint, "uid=p", "uid=q", 1), "unit", 409)
	consoleGet(t, h, endpoint, "unit", 200)
}

func TestAssessmentRequiresPlanIdentity(t *testing.T) {
	cfg, hash := testConsole(t, 0)
	cfg.ReadCluster = "east"
	cfg.ViewerTokenHash = sha256.Sum256([]byte("viewer"))
	h := New(cfg).Handler()
	path := "/api/v1/plans/first/assessment?uid=p&hash=" + hash
	consoleGet(t, h, path, "", 401)
	consoleGet(t, h, path, "viewer", 403)
	consoleGet(t, h, path+"&uid=x", "unit", 400)
	consoleGet(t, h, path, "unit", 503)
}
