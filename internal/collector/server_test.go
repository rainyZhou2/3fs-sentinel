package collector

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateConfig(t *testing.T) {
	for _, mode := range []string{"node", "aggregate"} {
		data, err := os.ReadFile("../../deploy/collector/" + mode + ".json")
		if err != nil {
			t.Fatal(err)
		}
		var c config
		if err := decode(data, &c); err != nil {
			t.Fatal(err)
		}
		if err := c.validate(); err != nil {
			t.Fatal(mode, err)
		}
		for _, mutate := range []func(*config){
			func(c *config) { c.Listen = "0.0.0.0:443" },
			func(c *config) { c.ClientCN = "*" },
			func(c *config) { c.MaxAge = 0 },
			func(c *config) { c.Timeout = c.MaxAge + 1 },
			func(c *config) { c.Cluster = "../secrets" },
			func(c *config) { c.Node = nil; c.Aggregate = nil },
			func(c *config) {
				if c.Node != nil {
					c.Node.Devices[0].Name = "../nvme0n1"
				} else {
					c.Aggregate.Nodes[0].Address = "https://other:9000/"
				}
			},
			func(c *config) {
				if c.Node != nil {
					c.Node.Devices[0].DiskIndex = nil
				} else {
					c.Aggregate.Nodes = append(c.Aggregate.Nodes, c.Aggregate.Nodes[0])
				}
			},
			func(c *config) {
				if c.Node != nil {
					c.Node.Devices[1].Identity = ""
				} else {
					c.Aggregate.Gateways[0].TLS.Key = "relative"
				}
			},
		} {
			var bad config
			if err := json.Unmarshal(data, &bad); err != nil {
				t.Fatal(err)
			}
			mutate(&bad)
			if err := bad.validate(); err == nil {
				t.Errorf("invalid %s accepted: %+v", mode, bad)
			}
		}
	}
}
func TestAccessAndFreshness(t *testing.T) {
	source := func(context.Context) (publication, error) {
		return publication{data: []byte("ok"), oldest: time.Now()}, nil
	}
	s := &service{clientCN: "unit", path: "/v1/telemetry", age: time.Minute, timeout: time.Second, collect: source, logger: slog.New(slog.NewJSONHandler(io.Discard, nil))}
	check := func(method, path, client string, status int) {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		if client != "" {
			req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{Subject: pkix.Name{CommonName: client}, NotAfter: time.Now().Add(time.Minute)}}}}
			if client == "expired" {
				req.TLS.VerifiedChains[0][0].Subject.CommonName = "unit"
				req.TLS.VerifiedChains[0][0].NotAfter = time.Now().Add(-time.Minute)
			}
		}
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, req)
		if rec.Code != status || strings.Contains(rec.Body.String(), "secret") {
			t.Fatalf("%s %s %s: %d %s", method, path, client, rec.Code, rec.Body.String())
		}
	}
	check("GET", "/readyz", "unit", 503)
	check("GET", "/healthz", "unit", 200)
	s.refresh(t.Context())
	check("GET", "/v1/telemetry", "", 403)
	check("GET", "/v1/telemetry", "other", 403)
	check("GET", "/v1/telemetry", "expired", 403)
	check("POST", "/v1/telemetry", "unit", 405)
	check("GET", "/v1/telemetry?override=1", "unit", 400)
	check("GET", "/v1/node", "unit", 404)
	check("GET", "/v1/telemetry", "unit", 200)
	s.collect = func(context.Context) (publication, error) { return publication{}, errors.New("secret") }
	s.refresh(t.Context())
	check("GET", "/v1/telemetry", "unit", 503)
	check("GET", "/metrics", "unit", 200)
	s.collect = func(context.Context) (publication, error) {
		return publication{data: []byte("old"), oldest: time.Now().Add(-time.Hour)}, nil
	}
	s.refresh(t.Context())
	check("GET", "/v1/telemetry", "unit", 503)
}

func TestCaptureBounds(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "value", "abc")
	if _, err := readFile(dir+"/value", 2, false); err == nil {
		t.Fatal("oversize file")
	}
	if err := os.Chmod(dir+"/value", 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := readFile(dir+"/value", 10, true); err == nil {
		t.Fatal("public credential")
	}
	var budget atomic.Int64
	budget.Store(5)
	for i := range 2 {
		stream := boundedStream{io.NopCloser(strings.NewReader("abc")), &budget}
		if _, err := io.ReadAll(stream); (err == nil) != (i == 0) {
			t.Fatal(i, err)
		}
	}
}
func TestSamplerCancellationAndSymlinks(t *testing.T) {
	root, n := sysFixture(t)
	s := sampler{root: root, node: n, cluster: "lab"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.read(ctx, time.Now()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := os.Rename(root+"/block", root+"/devices"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("devices", root+"/block"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.read(t.Context(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(root+"/block", root+"/backup"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(root+"/devices", root+"/block"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.read(t.Context(), time.Now()); err == nil {
		t.Fatal("absolute symlink accepted")
	}
}
