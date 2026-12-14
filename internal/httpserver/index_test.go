package httpserver

import (
	"context"
	"crypto/sha256"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestScopedConsole(t *testing.T) {
	cfg, hash := testConsole(t, 0)
	cfg.ReadCluster = "east"
	cfg.ViewerTokenHash = sha256.Sum256([]byte("detail"))
	cfg.SummaryTokenHash = sha256.Sum256([]byte("summary"))
	cfg.ConsoleEnabled = true
	cfg.ExportEnabled = false
	s := New(cfg)
	h := s.Handler()
	const overview = "/api/v1/overview?cluster=east"
	chains := "/api/v1/chains?cluster=east&hash=" + hash
	consoleGet(t, h, overview, "summary", 200)
	consoleGet(t, h, chains, "summary", 403)
	consoleGet(t, h, chains, "detail", 200)
	consoleGet(t, h, "/snapshot/export?cluster=east", "unit", 404)
	cfg.ExportEnabled = true
	s = New(cfg)
	h = s.Handler()
	for _, token := range []string{"summary", "detail"} {
		for _, path := range []string{"/api/v1/overview?cluster=west", overview + "&cluster=west", "/api/v1/plans?cluster=east", "/plans/p?cluster=east", "/snapshot/export?cluster=east", "/plans/p/analysis/export?cluster=east", "/api/v1/plans/p/rejoin?cluster=east"} {
			consoleGet(t, h, path, token, 403)
		}
	}
	s.exports <- struct{}{}
	s.simulations <- struct{}{}
	consoleGet(t, h, "/snapshot/export?cluster=east", "unit", 429)
	consoleGet(t, h, "/api/v1/simulate?cluster=east", "detail", 429)
	consoleGet(t, h, overview, "summary", 200)
}

func TestIndexVerificationAndCancellation(t *testing.T) {
	cfg, hash := testConsole(t, 0)
	s := New(cfg)
	h := s.Handler()
	path := "/api/v1/chains?cluster=east&hash=" + hash
	for _, hit := range []string{"false", "true"} {
		if w := consoleGet(t, h, path, "unit", 200); w.Header().Get("X-3fsrf-Index-Hit") != hit {
			t.Fatal("unexpected index status")
		}
	}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range 5 {
				r := httptest.NewRequest("GET", path, nil)
				r.Header.Set("Authorization", "Bearer unit")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != 200 {
					t.Errorf("read failed %d", w.Code)
				}
			}
		})
	}
	wg.Wait()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s.loading <- struct{}{}
	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(ctx, "GET", path, nil)
	r.Header.Set("Authorization", "Bearer unit")
	h.ServeHTTP(w, r)
	<-s.loading
	if w.Code != 504 {
		t.Fatal(w.Code)
	}
	dir, err := cfg.Store.Path(hash)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(dir, "targets.jsonl")
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(name, 0600); err != nil {
		t.Fatal(err)
	}
	raw[0] ^= 1
	if err := os.WriteFile(name, raw, 0600); err != nil {
		t.Fatal(err)
	}
	consoleGet(t, h, path, "unit", 404)
	if len(s.cache.pools[currentIndex].entries) != 0 {
		t.Fatal("corrupt index retained")
	}
}

func TestPlanPagination(t *testing.T) {
	cfg, _ := testConsole(t, 0)
	cfg.PlanPage = func(ctx context.Context, n int64, cursor string) (any, error) {
		if n != 10 || cursor != "next" {
			t.Fatalf("invalid page %d %q", n, cursor)
		}
		return map[string]any{"items": []string{"node-1"}}, nil
	}
	h := New(cfg).Handler()
	consoleGet(t, h, "/api/v1/plans?limit=10&continue=next", "unit", 200)
	for _, query := range []string{"limit=0", "limit=101", "continue=", "continue=a&continue=b", "cluster=north", "limit=5&limit=5"} {
		consoleGet(t, h, "/api/v1/plans?"+query, "unit", 400)
	}
}
