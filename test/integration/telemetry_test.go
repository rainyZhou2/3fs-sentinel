//go:build integration

package integration

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
)

func TestTelemetryTLS(t *testing.T) {
	files := certificates(t, t.TempDir())
	cert, err := tls.X509KeyPair(files["tls.crt"], files["tls.key"])
	checked(t, err)
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(files["ca.crt"]) {
		t.Fatal("fixture CA")
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.VerifiedChains) == 0 || r.Method != http.MethodGet {
			http.Error(w, "invalid request", 403)
			return
		}
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/v1", 302)
			return
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"clusterId": "lab", "version": "v1", "observedAt": time.Now().UTC().Add(-time.Second), "dataPathHealthy": true, "devices": []map[string]any{{"id": "ssd1", "kind": "NVMe", "healthy": true}}}); err != nil {
			t.Error(err)
		}
	}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca, Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	defer srv.Close()
	for _, path := range []string{"/v1", "/redirect"} {
		p, err := telemetry.New(srv.URL+path, files["ca.crt"], files["tls.crt"], files["tls.key"])
		checked(t, err)
		f, err := p.Collect(t.Context(), model.CollectInput{ClusterID: "lab"})
		if path == "/redirect" {
			if err == nil {
				t.Fatal("followed redirect")
			}
			continue
		}
		checked(t, err)
		if !f.Complete || len(f.Paths) != 2 || f.Paths[0].State != "Healthy" {
			t.Fatal(f)
		}
	}
}
