package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

type responder func(*http.Request) (*http.Response, error)

func (r responder) RoundTrip(req *http.Request) (*http.Response, error) { return r(req) }

func validOptions(t *testing.T) options {
	t.Helper()
	file := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(file, []byte(rand.Text()+rand.Text()+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return options{Limits: testLimits(), Endpoints: [2]string{"https://a.example", "https://b.example"}, Cluster: "east", TokenFile: file}
}

func TestInvalidSourceAndCredentials(t *testing.T) {
	cfg := validOptions(t)
	if _, err := cfg.client(); err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []string{"http://localhost", "https://a.example:443", "https://a.example/", "https://u@b.example", "https://b.example?q=a", "https://b.example:0", "https://b.example:70000", "https://b.example/url", "https://b.example#f"} {
		invalid := cfg
		invalid.Endpoints[1] = endpoint
		if _, err := invalid.client(); err == nil {
			t.Errorf("accepted %s", endpoint)
		}
	}
	if err := os.Chmod(cfg.TokenFile, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := readToken(cfg.TokenFile); err == nil {
		t.Fatal("accepted globally readable token")
	}
	if err := os.Chmod(cfg.TokenFile, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.TokenFile, []byte(rand.Text()+"\n"+rand.Text()), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readToken(cfg.TokenFile); err == nil {
		t.Fatal("accepted embedded newline")
	}
}

func writeBaseline(t *testing.T, store artifact.Store, at time.Time) artifact.Manifest {
	t.Helper()
	q := model.DataQuality{Source: "test", ObservedAt: at, StaleAfter: at.Add(time.Minute), Complete: true, MappingVersion: model.StateMappingV1}
	snap := model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "east", ConfigVersion: "9", CreatedAt: at, ObservedAt: at, Quality: q,
		Capabilities: model.CapabilitySet{ChainVersionCapture: true, ConfigVersion: "9"},
		Nodes:        []model.ServiceNode{{ID: "n", Role: "Storage", Quality: q}}, Targets: []model.Target{{ID: "t", NodeID: "n", State: model.Serving, Quality: q}},
		Chains:      []model.Chain{{ID: "c", OrderedTargetIDs: []string{"t"}, Version: "1", Quality: q}},
		ChainTables: []model.ChainTable{{ID: "table", Version: "1", ChainIDs: []string{"c"}, Quality: q}}}
	m, err := store.PutSnapshot(&snap)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestReplicaIntegrity(t *testing.T) {
	cfg := validOptions(t)
	token, err := readToken(cfg.TokenFile)
	if err != nil {
		t.Fatal(err)
	}
	manifest := writeBaseline(t, artifact.Store{Root: t.TempDir()}, time.Now().UTC())
	for _, tc := range []struct {
		name, fail string
		fatal      bool
	}{
		{"valid", "ok", false}, {"authorization", "auth_failed", true}, {"redirect", "unexpected_http_status", true},
		{"premature", "capture_incomplete", false}, {"duplicate", "invalid_json", true}, {"age", "stale", false},
		{"implausible", "invalid_metadata", true}, {"changed", "invalid_manifest", true}, {"tampered", "invalid_manifest", true},
		{"header", "invalid_metadata", true}, {"missing", "snapshot_unavailable", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := http.Client{Transport: responder(func(r *http.Request) (*http.Response, error) {
				if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer "+token || r.URL.Query().Get("cluster") != "east" {
					t.Fatal("invalid request")
				}
				reply := &http.Response{StatusCode: 200, Header: http.Header{}}
				reply.Header.Set("X-3fsrf-Leader", "true")
				reply.Header.Set("Content-Type", "application/json")
				var data string
				switch r.URL.Path {
				case "/capabilities":
					data = `{"snapshotHash":"` + manifest.ContentHash + `","lastCaptureComplete":true,"configVersion":"9","leader":true,"chunkLevelVerified":false}`
					switch tc.name {
					case "authorization":
						reply.StatusCode = 403
					case "redirect":
						reply.StatusCode = 302
					case "duplicate":
						data = strings.Replace(data, `"leader":true`, `"leader":false,"leader":true`, 1)
					case "premature":
						data = strings.Replace(data, `"lastCaptureComplete":true`, `"lastCaptureComplete":false`, 1)
					case "header":
						reply.Header.Set("X-3fsrf-Leader", "false")
					}
				case "/snapshot/summary":
					if r.URL.Query().Get("hash") != manifest.ContentHash {
						t.Fatal("unpinned query")
					}
					reply.Header.Set("X-3fsrf-Age-Seconds", "0")
					reply.Header.Set("X-3fsrf-Stale", "false")
					m := manifest
					switch tc.name {
					case "age":
						reply.Header.Set("X-3fsrf-Stale", "true")
					case "implausible":
						reply.Header.Set("X-3fsrf-Age-Seconds", "-2")
					case "changed":
						m.ClusterID = "wrong"
					case "tampered":
						m.Release = "changed"
					case "missing":
						reply.StatusCode = 404
					}
					raw, err := json.Marshal(m)
					if err != nil {
						t.Fatal(err)
					}
					data = string(raw)
				default:
					t.Fatal("unknown path")
				}
				reply.Body = io.NopCloser(strings.NewReader(data))
				return reply, nil
			})}
			got := cfg.poll(context.Background(), &client, cfg.Endpoints[0], token)
			if tc.name == "premature" && (got.Observed == nil || got.Hash != manifest.ContentHash) {
				t.Fatal("lost the last readable snapshot")
			}
			if got.Status != tc.fail || got.Fatal != tc.fatal {
				t.Fatalf("unexpected sample: %+v", got)
			}
		})
	}
}
