//go:build integration

package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/httpserver"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestOnlineLabEvidence(t *testing.T) {
	store := artifact.Store{Root: t.TempDir()}
	capture := fieldSnapshot(t, time.Now().UTC().Truncate(time.Second))
	m, err := store.PutSnapshot(capture)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := model.CanonicalHash(model.DefaultPolicy(m.ClusterID))
	if err != nil {
		t.Fatal(err)
	}
	for _, pin := range []string{policy, "", "sha256:" + strings.Repeat("a", 64)} {
		cfg := httpserver.Config{TokenHash: sha256.Sum256([]byte("unit")), Store: store, ExportEnabled: true, LatestSnapshot: func(context.Context, string) (httpserver.CaptureStatus, error) {
			return httpserver.CaptureStatus{ObservationPolicyHash: pin, Hash: m.ContentHash, ConfigVersion: m.ConfigVersion, Complete: true}, nil
		}}
		server := httptest.NewServer(httpserver.New(cfg).Handler())
		t.Cleanup(server.Close)
		args := []string{"--server", server.URL, "--cluster", m.ClusterID, "--token-file", writePlan(t, "unit")}
		expected := 0
		if pin != policy {
			expected = 10
		}
		out := runCLI(t, expected, append([]string{"lab", "verify", "--release", "e23f2af"}, args...)...)
		if !strings.Contains(string(out), `"online": true`) {
			t.Fatal(string(out))
		}
		args[len(args)-1] = writePlan(t, "invalid")
		runCLI(t, 5, append([]string{"lab", "verify", "--release", "e23f2af"}, args...)...)
		args[len(args)-1] = writePlan(t, "unit")
		path := writePlan(t, `{"version":"v2","release":"e23f2af","id":"test","workload":"training","maxReadMAEBps":0,"minRecoveryHitRate":1}`)
		dir := filepath.Join(t.TempDir(), "pinned")
		out = runCLI(t, expected, append([]string{"lab", "prepare", "Node", "b", "--criteria", path, "-o", dir}, args...)...)
		if expected == 0 {
			var rec forecast
			if err := json.Unmarshal(out, &rec); err != nil || rec.Version != "v2" || rec.Criteria == nil || !rec.Criteria.valid() || rec.Criteria.ID != "test" {
				t.Fatal(string(out), err)
			}
		}
	}
}

// The sockets and byte counts are real. Window timestamps, device observations
// and the recovery rate use the same deterministic timeline as the replay test.
func TestLoopbackReplicaLoss(t *testing.T) {
	payload := bytes.Repeat([]byte{0x2a}, 9000)
	replica := func(data []byte) *httptest.Server {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, err := w.Write(data); err != nil {
				t.Errorf("replica write: %v", err)
			}
		}))
		t.Cleanup(server.Close)
		return server
	}
	client := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	servers := []*httptest.Server{replica(payload), replica(payload), replica(payload)}
	fetch := func(index int) ([]byte, error) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, servers[index].URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		b, err := io.ReadAll(io.LimitReader(res.Body, int64(len(payload)+1)))
		if err = errors.Join(err, res.Body.Close()); err != nil || res.StatusCode != 200 || !bytes.Equal(b, payload) {
			t.Fatal("corrupt response", err)
		}
		return b, nil
	}
	at := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	observe := func(when time.Time) *model.ClusterSnapshot {
		s := fieldSnapshot(t, when)
		var active []int
		for i := range servers {
			if _, err := fetch(i); err != nil {
				s.Targets[i].State, s.Targets[i].RawPublicState = model.Offline, "OFFLINE"
			} else {
				active = append(active, i)
			}
		}
		if len(active) == 0 {
			t.Fatal("all replicas unavailable")
		}
		totals := make([]int, len(servers))
		for i := 0; i < 6; i++ {
			id := active[i%len(active)]
			data, err := fetch(id)
			if err != nil {
				t.Fatal(err)
			}
			totals[id] += len(data)
		}
		for i := range s.Metrics {
			m := &s.Metrics[i]
			rate := float64(totals[i]) / m.WindowEnd.Sub(m.WindowStart).Seconds()
			m.ReadBPS = &rate
		}
		return s
	}
	baseline := observe(at)
	servers[1].Close()
	post := observe(at.Add(32 * time.Minute))
	if post.Targets[1].State != model.Offline || *post.Metrics[1].ReadBPS != 0 {
		t.Fatal("stopped replica still serving")
	}
	during := syncSnapshot(fieldSnapshot(t, at.Add(35*time.Minute)))
	data, err := fetch(0)
	if err != nil {
		t.Fatal(err)
	}
	sink := bytes.Clone(data)
	if sha256.Sum256(sink) != sha256.Sum256(payload) {
		t.Fatal("repaired data differs")
	}
	servers[1] = replica(sink)
	rejoined := observe(at.Add(70 * time.Minute))
	testClosedDrill(t, baseline, post, during, rejoined)
}
