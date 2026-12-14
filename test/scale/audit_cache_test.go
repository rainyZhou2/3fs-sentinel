package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/httpserver"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func trendCacheFixture(b *testing.B) (httpserver.Config, string, string) {
	b.Helper()
	s, m := captureFull(b, fullAdmin{shape{Nodes: 128, Chains: 100000, Workloads: 5000}})
	store := artifact.Store{Root: b.TempDir()}
	written, err := store.PutSnapshot(s)
	if err != nil || written.ContentHash != m.ContentHash {
		b.Fatal(err)
	}
	cfg := httpserver.Config{Store: store, TokenHash: sha256.Sum256([]byte("unit")), ConsoleEnabled: true, LatestSnapshot: func(context.Context, string) (httpserver.CaptureStatus, error) {
		return httpserver.CaptureStatus{Hash: m.ContentHash, ConfigVersion: m.ConfigVersion, Complete: true}, nil
	}}

	s.ObservedAt = s.ObservedAt.Add(-time.Second)
	s.Quality.ObservedAt = s.ObservedAt
	old, err := store.PutSnapshot(s)
	if err != nil {
		b.Fatal(err)
	}
	return cfg, url.QueryEscape(m.ContentHash), url.QueryEscape(old.ContentHash)
}

func BenchmarkAuditTrendCache(b *testing.B) {
	cfg, current, priorHash := trendCacheFixture(b)
	runtime.GC()
	b.ResetTimer()
	for range b.N {
		h := httpserver.New(cfg).Handler()
		for step, route := range []string{"chains", "chains", "trends", "chains", "trends", "trends", "chains"} {
			path := fmt.Sprintf("/api/v1/%s?cluster=scale&hash=%s&limit=25", route, current)
			if route == "trends" {
				path += "&before=" + priorHash
			}
			req := httptest.NewRequest("GET", path, nil)
			req.Header.Set("Authorization", "Bearer unit")
			w := httptest.NewRecorder()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			h.ServeHTTP(w, req)
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			hit, prior := w.Header().Get("X-3fsrf-Index-Hit"), w.Header().Get("X-3fsrf-Before-Index-Hit")
			b.Logf("%d %s %d hit=%s before-hit=%s time=%v bytes allocated=%d", step, route, w.Code, hit, prior, elapsed, after.TotalAlloc-before.TotalAlloc)
			if hit != fmt.Sprint(step > 0) || route == "trends" && prior != fmt.Sprint(step > 2) {
				b.Errorf("unnecessary rebuild or missing per-snapshot cache status at step %d", step)
			}
			if w.Code != 200 {
				b.Fatal(w.Body.String())
			}
		}
		reportCacheRSS(b)
	}
}

func reportCacheRSS(b *testing.B) {
	b.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		b.Fatal(err)
	}
	if runtime.GOOS == "linux" {
		usage.Maxrss *= 1024
	}
	b.ReportMetric(float64(usage.Maxrss), "peakRSS-B")
}

func BenchmarkConcurrentTrendPages(b *testing.B) {
	cfg, current, prior := trendCacheFixture(b)
	runtime.GC()
	b.ResetTimer()
	routes := []string{"chains", "targets", "trends"}
	for range b.N {
		h := httpserver.New(cfg).Handler()
		const samples = 20
		var times [3][samples]time.Duration
		rebuilds := 0
		for round := range samples + 1 {
			var wg sync.WaitGroup
			start := make(chan struct{})
			var misses [3]int
			for i, route := range routes {
				wg.Go(func() {
					path := fmt.Sprintf("/api/v1/%s?cluster=scale&hash=%s&offset=%d&limit=25", route, current, round*25)
					if route == "trends" {
						path += "&before=" + prior
					}
					req := httptest.NewRequest("GET", path, nil)
					req.Header.Set("Authorization", "Bearer unit")
					w := httptest.NewRecorder()
					<-start
					begin := time.Now()
					h.ServeHTTP(w, req)
					if round > 0 {
						times[i][round-1] = time.Since(begin)
					}
					if w.Code != 200 {
						b.Errorf("round %d %s: %d", round, route, w.Code)
						return
					}
					if w.Header().Get("X-3fsrf-Index-Hit") != "true" {
						misses[i]++
					}
					if route == "trends" && w.Header().Get("X-3fsrf-Before-Index-Hit") != "true" {
						misses[i]++
					}
				})
			}
			close(start)
			wg.Wait()
			for _, count := range misses {
				rebuilds += count
			}
		}
		if rebuilds != 2 {
			b.Fatalf("expected exactly two cold loads, got %d", rebuilds)
		}
		b.ReportMetric(float64(rebuilds), "cold-loads")
		for i, route := range routes {
			slices.Sort(times[i][:])
			b.ReportMetric(float64(times[i][18].Microseconds())/1000, "ms/"+route+"-p95")
		}
		reportCacheRSS(b)
	}
}
