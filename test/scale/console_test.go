package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/internal/httpserver"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"
)

func BenchmarkConsolePages(b *testing.B) {
	s, m := captureFull(b, fullAdmin{shape{Nodes: 128, Chains: 100000, Workloads: 5000}})
	store := artifact.Store{Root: b.TempDir()}
	written, err := store.PutSnapshot(s)
	if err != nil || written.ContentHash != m.ContentHash {
		b.Fatal(err)
	}
	cfg := httpserver.Config{Store: store, TokenHash: sha256.Sum256([]byte("unit")), ConsoleEnabled: true, LatestSnapshot: func(context.Context, string) (httpserver.CaptureStatus, error) {
		return httpserver.CaptureStatus{Hash: m.ContentHash, ConfigVersion: m.ConfigVersion, Complete: true}, nil
	}}
	runtime.GC()
	b.ResetTimer()
	for range b.N {
		h := httpserver.New(cfg).Handler()
		var hot []time.Duration
		for i := 0; i <= 20; i++ {
			req := httptest.NewRequest("GET", fmt.Sprintf("/api/v1/chains?cluster=scale&hash=%s&offset=%d&limit=25", url.QueryEscape(m.ContentHash), i*25), nil)
			req.Header.Set("Authorization", "Bearer unit")
			w := httptest.NewRecorder()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			h.ServeHTTP(w, req)
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			if i < 3 {
				b.Logf("offset %d response %d allocated %d duration %v", i*25, w.Body.Len(), after.TotalAlloc-before.TotalAlloc, elapsed)
			}
			if w.Code != 200 || w.Header().Get("X-3fsrf-Index-Hit") != fmt.Sprint(i > 0) {
				b.Fatal("query did not use expected index", i, w.Code)
			}
			if i > 0 {
				hot = append(hot, elapsed)
			}
		}
		var usage syscall.Rusage
		if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
			b.Fatal(err)
		}
		if runtime.GOOS == "linux" {
			usage.Maxrss *= 1024
		}
		b.ReportMetric(float64(usage.Maxrss), "peakRSS-B")
		slices.Sort(hot)
		b.ReportMetric(float64(hot[18].Microseconds())/1000, "ms/hot-p95")
	}
}
