package httpserver

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/prometheus/client_golang/prometheus"
)

func mixedConsole(t *testing.T) (Config, map[string]string) {
	t.Helper()
	cfg, current := testConsole(t, 0)
	snap, _, err := cfg.Store.GetSnapshot(current, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	hashes := map[string]string{"east": current}
	for _, cluster := range []string{"west", "east"} {
		snap.ClusterID = cluster
		if cluster == "west" {
			m, err := cfg.Store.PutSnapshot(snap)
			if err != nil {
				t.Fatal(err)
			}
			hashes[cluster] = m.ContentHash
		}
		old := snap.Clone()
		old.ObservedAt = old.ObservedAt.Add(-time.Second)
		m, err := cfg.Store.PutSnapshot(old)
		if err != nil {
			t.Fatal(err)
		}
		hashes[cluster+"-old"] = m.ContentHash
	}
	cfg.Registry = prometheus.NewRegistry()
	cfg.LatestSnapshot = func(ctx context.Context, id string) (CaptureStatus, error) {
		return CaptureStatus{Hash: hashes[id], ConfigVersion: "2", Complete: true}, ctx.Err()
	}
	return cfg, hashes
}

func TestAuditTrendCache(t *testing.T) {
	cfg, hashes := mixedConsole(t)
	h := New(cfg).Handler()
	for i := range 3 {
		for _, cluster := range []string{"east", "west"} {
			fixed := "?cluster=" + cluster + "&hash=" + hashes[cluster]
			for _, route := range []string{"chains", "trends", "targets"} {
				path := "/api/v1/" + route + fixed + fmt.Sprintf("&offset=%d&limit=1", i)
				if route == "trends" {
					path += "&before=" + hashes[cluster+"-old"]
				}
				w := consoleGet(t, h, path, "unit", 200)
				hit := w.Header().Get("X-3fsrf-Index-Hit")
				prior := w.Header().Get("X-3fsrf-Before-Index-Hit")
				if hit != fmt.Sprint(i > 0 || route != "chains") || route == "trends" && prior != fmt.Sprint(i > 0) {
					t.Errorf("unexpected rebuild: %s iteration %d route %s hit=%s before-hit=%s", cluster, i, route, hit, prior)
				}
			}
		}
	}
	consoleGet(t, h, "/api/v1/chains?cluster=east&hash="+hashes["west"], "unit", 404)
}

func TestCacheObservability(t *testing.T) {
	cfg, hashes := mixedConsole(t)
	srv := New(cfg)
	h := srv.Handler()
	path := "/api/v1/chains?cluster=east&hash=" + hashes["east"]
	for range 2 {
		consoleGet(t, h, path, "unit", 200)
	}
	srv.workers <- struct{}{}
	srv.workers <- struct{}{}
	consoleGet(t, h, path, "unit", 429)
	<-srv.workers
	<-srv.workers
	r := httptest.NewRequest("GET", "/metrics", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	charge := cacheRequest(t, cfg, hashes["east"], currentIndex).bytes
	for _, sample := range []string{
		fmt.Sprintf(`srf_console_index_verified_bytes_total{route="chains",scope="current"} %d`, charge*2),
		fmt.Sprintf(`srf_console_index_bytes{scope="current"} %d`, charge),
		`srf_console_index_total{result="hit",route="chains",scope="current"} 1`,
		`srf_console_index_total{result="rebuilt",route="chains",scope="current"} 1`,
		`srf_console_index_build_duration_seconds_count{route="chains",scope="current"} 1`,
		`srf_console_rejections_total{role="operator",route="chains"} 1`,
		`srf_console_request_duration_seconds_count{role="operator",route="chains"} 2`} {
		if !strings.Contains(w.Body.String(), sample) {
			t.Errorf("missing %s", sample)
		}
	}
	if strings.Contains(w.Body.String(), hashes["east"]) || strings.Contains(w.Body.String(), `cluster="east"`) {
		t.Fatal("unbounded labels")
	}
}

func cacheRequest(t *testing.T, cfg Config, hash, scope string) indexRequest {
	t.Helper()
	path, err := cfg.Store.Path(hash)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := artifact.ReadManifest(path, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	req := indexRequest{route: "chains", scope: scope, path: path, manifest: manifest}
	for _, section := range manifest.Sections {
		req.bytes += section.Bytes
	}
	return req
}

// Signal that the request has reached its first blocking select.
type waitingContext struct {
	context.Context
	once  sync.Once
	ready chan struct{}
}

func (c *waitingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.ready) })
	return c.Context.Done()
}

func TestCacheCoalescesAndTransfersCanceledLoads(t *testing.T) {
	cfg, hash := testConsole(t, 0)
	req := cacheRequest(t, cfg, hash, currentIndex)
	type response struct {
		idx *queryIndex
		hit bool
		err error
	}
	for _, scenario := range []string{"share", "owner canceled", "waiter canceled"} {
		t.Run(scenario, func(t *testing.T) {
			srv := New(cfg)
			if cap(srv.loading) != 1 {
				t.Fatal("more than one concurrent decoder")
			}
			srv.loading <- struct{}{}
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			start := func() (<-chan response, context.CancelFunc) {
				t.Helper()
				child, cancel := context.WithCancel(ctx)
				waiting := &waitingContext{Context: child, ready: make(chan struct{})}
				result := make(chan response, 1)
				go func() {
					idx, hit, err := srv.indexFor(waiting, req)
					result <- response{idx, hit, err}
				}()
				select {
				case <-waiting.ready:
				case <-ctx.Done():
					cancel()
					t.Fatal("request failed to reach load or wait", ctx.Err())
				}
				return result, cancel
			}
			receive := func(ch <-chan response) response {
				t.Helper()
				select {
				case result := <-ch:
					return result
				case <-ctx.Done():
					t.Fatal("index load did not terminate", ctx.Err())
					return response{}
				}
			}
			owner, cancelOwner := start()
			defer cancelOwner()
			waiter, cancelWaiter := start()
			defer cancelWaiter()
			var loaded response
			switch scenario {
			case "owner canceled":
				cancelOwner()
				if r := receive(owner); !errors.Is(r.err, context.Canceled) || r.idx != nil {
					t.Fatal(r)
				}
				<-srv.loading
				loaded = receive(waiter)
			case "waiter canceled":
				cancelWaiter()
				if r := receive(waiter); !errors.Is(r.err, context.Canceled) || r.idx != nil {
					t.Fatal(r)
				}
				<-srv.loading
				loaded = receive(owner)
			default:
				<-srv.loading
				loaded = receive(owner)
				shared := receive(waiter)
				if shared.err != nil || !shared.hit || shared.idx != loaded.idx {
					t.Fatal("duplicate decoder", shared, loaded)
				}
			}
			if loaded.err != nil || loaded.hit || loaded.idx == nil || len(srv.cache.loads) != 0 || len(srv.loading) != 0 {
				t.Fatal(loaded)
			}
			srv.loading <- struct{}{}
			reused, hit, err := srv.indexFor(ctx, req)
			<-srv.loading
			if err != nil || !hit || reused != loaded.idx {
				t.Fatal("hit waited for cold loader", err)
			}
		})
	}
}

func TestCacheBudgetAndExpiry(t *testing.T) {
	cfg, hashes := mixedConsole(t)
	srv := New(cfg)
	current := cacheRequest(t, cfg, hashes["east"], currentIndex)
	old := cacheRequest(t, cfg, hashes["east-old"], historyIndex)
	check := func(req indexRequest, hit bool) *queryIndex {
		t.Helper()
		idx, got, err := srv.indexFor(t.Context(), req)
		if err != nil || got != hit || idx == nil {
			t.Fatal(req.scope, got, err)
		}
		return idx
	}
	first := check(current, false)
	pool := srv.cache.pools[historyIndex]
	pool.budget = old.bytes - 1
	for range 2 {
		check(old, false)
	}
	if pool.bytes != 0 || len(pool.entries) != 0 || check(current, true) != first {
		t.Fatal("over-budget graph retained or current evicted")
	}
	pool.budget = old.bytes
	prior := check(old, false)
	if pool.bytes != old.bytes || check(old, true) != prior {
		t.Fatal("exact budget rejected")
	}
	prior.until = time.Now()
	if next := check(old, false); next == prior || pool.bytes != old.bytes {
		t.Fatal("expired index reused")
	}
	west := cacheRequest(t, cfg, hashes["west-old"], historyIndex)
	pool.budget = max(west.bytes, old.bytes)
	check(west, false)
	check(old, false)
	if pool.bytes > pool.budget || len(pool.entries) != 1 {
		t.Fatal("byte budget exceeded")
	}
	pool.budget = west.bytes + old.bytes
	pool.slots = 1
	check(west, false)
	if len(pool.entries) != 1 || pool.entries[0].hash != west.manifest.ContentHash || check(current, true) != first {
		t.Fatal("slot budget or pool isolation violated")
	}
}

func TestHistoricalTamperingEvictsOnlyThatSnapshot(t *testing.T) {
	cfg, hashes := mixedConsole(t)
	srv := New(cfg)
	h := srv.Handler()
	path := "/api/v1/chains?cluster=east&hash=" + hashes["east"]
	trend := "/api/v1/trends?cluster=east&hash=" + hashes["east"] + "&before=" + hashes["east-old"]
	consoleGet(t, h, trend, "unit", 200)
	old := cacheRequest(t, cfg, hashes["east-old"], historyIndex)
	file := filepath.Join(old.path, "targets.jsonl")
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	data[1] ^= 1
	if err := os.Chmod(file, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	consoleGet(t, h, trend, "unit", 422)
	if len(srv.cache.pools[historyIndex].entries) != 0 {
		t.Fatal("tampered snapshot retained")
	}
	if w := consoleGet(t, h, path, "unit", 200); w.Header().Get("X-3fsrf-Index-Hit") != "true" {
		t.Fatal("current snapshot evicted")
	}
}
