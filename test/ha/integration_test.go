//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/httpserver"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

type localJournal struct {
	bytes.Buffer
	after func(record)
}

func (w *localJournal) Write(p []byte) (int, error) {
	var v record
	if err := json.Unmarshal(p, &v); err != nil {
		return 0, err
	}
	w.after(v)
	return w.Buffer.Write(p)
}

func TestLocalHTTPSContinuity(t *testing.T) {
	cfg := validOptions(t)
	token, err := readToken(cfg.TokenFile)
	if err != nil {
		t.Fatal(err)
	}
	store := artifact.Store{Root: t.TempDir()}
	var latest atomic.Value
	latest.Store(writeBaseline(t, store, time.Now().UTC()))
	var phase atomic.Int32
	for slot := range 2 {
		h := httpserver.New(httpserver.Config{
			Store: store, TokenHash: sha256.Sum256([]byte(token)),
			Leader: func() bool { return (slot == 0) == (phase.Load() == 0) },
			LatestSnapshot: func(ctx context.Context, id string) (httpserver.CaptureStatus, error) {
				m := latest.Load().(artifact.Manifest)
				return httpserver.CaptureStatus{Hash: m.ContentHash, Complete: true, ConfigVersion: m.ConfigVersion}, ctx.Err()
			},
		}).Handler()
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" || (r.URL.Path != "/capabilities" && r.URL.Path != "/snapshot/summary") {
				t.Error("unexpected controller operation")
				w.WriteHeader(403)
				return
			}
			if slot == 0 && phase.Load() == 1 {
				w.WriteHeader(503)
				return
			}
			h.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		cfg.Endpoints[slot] = srv.URL
		cfg.CAFile = filepath.Join(t.TempDir(), "ca.pem")
		if err := os.WriteFile(cfg.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	cfg.Limits.Duration = 3 * time.Second
	journal := &localJournal{}
	var final record
	journal.after = func(r record) {
		if r.Kind == "summary" {
			final = r
		}
		if r.Kind != "sample" {
			return
		}
		switch r.State.Polls {
		case 1:
			phase.Store(1)
		case 2:
			if r.Samples[0].Status != "http_503" || r.State.Confirmed != 0 {
				t.Fatal("credited missing peer", r)
			}
			latest.Store(writeBaseline(t, store, time.Now().UTC()))
			phase.Store(2)
		}
	}
	if err := cfg.run(t.Context(), journal); err != nil {
		t.Fatal(err, journal.String())
	}
	if !final.Passed || final.Covered24h || final.State.Confirmed != 1 || final.State.Advances != 1 || final.State.ImpairedPolls != 1 || final.State.Elapsed < cfg.Limits.Duration {
		t.Fatal("invalid evidence", final)
	}
	for _, private := range []string{cfg.Cluster, cfg.Endpoints[0], cfg.Endpoints[1], token} {
		if strings.Contains(journal.String(), private) {
			t.Fatal("sensitive data logged")
		}
	}
	cfg.ServerName = "untrusted.invalid"
	var invalid bytes.Buffer
	if err := cfg.run(t.Context(), &invalid); err == nil || !strings.Contains(invalid.String(), "tls_verification_failed") {
		t.Fatal("accepted incorrect TLS identity")
	}
}
