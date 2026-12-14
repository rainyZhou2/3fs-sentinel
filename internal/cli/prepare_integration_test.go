//go:build integration

package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/httpserver"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestLiveForecast(t *testing.T) {
	store := artifact.Store{Root: t.TempDir()}
	m, err := store.PutSnapshot(healthySnapshot(t, time.Now().UTC().Truncate(time.Second)))
	if err != nil {
		t.Fatal(err)
	}
	for _, code := range []int{0, 10, 5} {
		current := code != 10
		cfg := httpserver.Config{TokenHash: sha256.Sum256([]byte("unit")), Store: store, ExportEnabled: true, LatestSnapshot: func(context.Context, string) (httpserver.CaptureStatus, error) {
			return httpserver.CaptureStatus{Hash: m.ContentHash, ConfigVersion: m.ConfigVersion, Complete: current}, nil
		}}
		server := httptest.NewServer(httpserver.New(cfg).Handler())
		defer server.Close()
		dir := filepath.Join(t.TempDir(), "drill")
		token := "unit"
		if code == 5 {
			token = "invalid"
		}
		out := runCLI(t, code, "lab", "prepare", "Node", "b", "--server", server.URL, "--cluster", m.ClusterID, "--token-file", writePlan(t, token), "-o", dir)
		if code != 0 {
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatal("published unconfirmed forecast")
			}
			continue
		}
		var record struct {
			BaselineHash, AnalysisHash string
			PreparedAt                 time.Time
		}
		if err := json.Unmarshal(out, &record); err != nil || record.BaselineHash != m.ContentHash || record.PreparedAt.Before(m.CreatedAt) {
			t.Fatal(string(out), err)
		}
		_, meta, err := artifact.ReadAnalysisWithManifest(filepath.Join(dir, "analysis"), artifact.DefaultLimits())
		if err != nil || record.AnalysisHash != meta.ContentHash {
			t.Fatal(err, string(out))
		}
		if _, err := os.Stat(filepath.Join(dir, "prediction.json")); err != nil {
			t.Fatal(err)
		}
		runCLI(t, 0, "plan", "replay", "--input", filepath.Join(dir, "baseline"), "--analysis", filepath.Join(dir, "analysis"))
	}
}
