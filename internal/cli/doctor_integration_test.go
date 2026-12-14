//go:build integration

package cli

import (
	"context"
	"crypto/sha256"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/httpserver"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestDoctorOnline(t *testing.T) {
	store := artifact.Store{Root: t.TempDir()}
	m, err := store.PutSnapshot(healthySnapshot(t, time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	for _, complete := range []bool{true, false} {
		cfg := httpserver.Config{TokenHash: sha256.Sum256([]byte("unit")), Store: store, ExportEnabled: true, LatestSnapshot: func(_ context.Context, id string) (httpserver.CaptureStatus, error) {
			return httpserver.CaptureStatus{Hash: m.ContentHash, Complete: complete, ConfigVersion: m.ConfigVersion}, nil
		}}
		server := httptest.NewServer(httpserver.New(cfg).Handler())
		defer server.Close()
		args := []string{"doctor", "--server", server.URL, "--cluster", m.ClusterID, "--token-file"}
		runCLI(t, 5, append(args, writePlan(t, "wrong"))...)
		code := 0
		if !complete {
			code = 10
		}
		out := runCLI(t, code, append(args, writePlan(t, "unit"))...)
		if !strings.Contains(string(out), "LatestCapture") {
			t.Fatal(string(out))
		}
	}
}
