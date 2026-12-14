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
	for _, tc := range []struct {
		complete bool
		pin      string
	}{{true, ""}, {false, ""}, {true, "sha256:" + strings.Repeat("a", 64)}} {
		cfg := httpserver.Config{TokenHash: sha256.Sum256([]byte("unit")), Store: store, ExportEnabled: true, LatestSnapshot: func(_ context.Context, id string) (httpserver.CaptureStatus, error) {
			return httpserver.CaptureStatus{Hash: m.ContentHash, Complete: tc.complete, ObservationPolicyHash: tc.pin, ConfigVersion: m.ConfigVersion}, nil
		}}
		server := httptest.NewServer(httpserver.New(cfg).Handler())
		defer server.Close()
		args := []string{"doctor", "--server", server.URL, "--cluster", m.ClusterID, "--token-file"}
		runCLI(t, 5, append(args, writePlan(t, "wrong"))...)
		code := 0
		if !tc.complete || tc.pin != "" {
			code = 10
		}
		out := runCLI(t, code, append(args, writePlan(t, "unit"))...)
		if !strings.Contains(string(out), "LatestCapture") {
			t.Fatal(string(out))
		}
	}
}
