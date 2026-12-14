//go:build integration

package collector

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/command"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/server"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type recordedAdmin struct{}

func (recordedAdmin) Run(_ context.Context, name, table, _ string, w io.Writer) (command.Result, error) {
	if table != "" {
		name = "by-table"
	}
	data, err := os.ReadFile("../provider/admin/testdata/" + name + ".txt")
	if err != nil {
		return command.Result{}, err
	}
	changed := strings.NewReplacer("102(SERVING", "102(SYNCING", "TAIL  SERVING", "TAIL  SYNCING").Replace(string(data))
	result := command.Result{CommandID: name, StartedAt: time.Now()}
	w.(interface{ SetCommandMetadata(string, time.Time) }).SetCommandMetadata(name, result.StartedAt)
	_, err = io.WriteString(w, changed)
	return result, err
}

func collectorTLSFixture(t *testing.T, dir string) (tlsFiles, []byte, []byte) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(err)
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "unit"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	must(err)
	priv, err := x509.MarshalPKCS8PrivateKey(key)
	must(err)
	crt := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	pk := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: priv})
	files := tlsFiles{CA: dir + "/ca.crt", Cert: dir + "/tls.crt", Key: dir + "/tls.key"}
	for path, data := range map[string][]byte{files.CA: crt, files.Cert: crt, files.Key: pk} {
		must(os.WriteFile(path, data, 0600))
	}
	return files, crt, pk
}

func launchGateway(t *testing.T, files tlsFiles, runner server.Runner, logger *slog.Logger) gateway {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tlsGateway, err := server.NewCertificateSource(server.TLSFiles{CertFile: files.Cert, KeyFile: files.Key, ClientCAFile: files.CA})
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsGateway.Config())))
	gatewayv1.RegisterAdminGatewayServer(g, server.New(server.Config{ClusterID: "lab", Release: "e23f2af", AllowedClients: map[string]bool{"unit": true}, PerClientRate: 100, GlobalRate: 100}, runner, logger))
	go func() {
		if err := g.Serve(listener); err != nil && err != grpc.ErrServerStopped {
			t.Error(err)
		}
	}()
	t.Cleanup(g.Stop)
	return gateway{Address: listener.Addr().String(), ServerName: "127.0.0.1", TLS: files}
}

func TestCollectorMTLS(t *testing.T) {
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	files, crt, pk := collectorTLSFixture(t, dir)
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	gw := launchGateway(t, files, recordedAdmin{}, logger)

	root, n := sysFixture(t)
	cfg := config{Version: "v1", Listen: "127.0.0.1:9461", Cluster: "lab", TLS: files, ClientCN: "unit", Interval: 5, Timeout: 10, MaxAge: 60, Node: &n}
	launch := func(c config) (*service, string) {
		must(c.validate())
		svc, err := c.newService(logger, root)
		must(err)
		svc.refresh(t.Context())
		ts := httptest.NewUnstartedServer(svc)
		ts.TLS, err = files.load(true)
		must(err)
		ts.StartTLS()
		t.Cleanup(ts.Close)
		return svc, ts.URL
	}
	node, url := launch(cfg)
	now := time.Now().UTC().Truncate(time.Second)
	feed := strings.NewReplacer("2027-01-15T08:00:00Z", now.Format(time.RFC3339), "2027-01-15T07:30:00Z", now.Add(-time.Minute*30).Format(time.RFC3339)).Replace(progress)
	write(t, dir, "sync.json", feed)
	cfg.Node = nil
	cfg.Aggregate = &aggregateConfig{TLS: files, Nodes: []endpoint{{ID: "1", Address: strings.TrimPrefix(url, "https://")}}, Gateways: []gateway{gw}, RecoveryFile: dir + "/sync.json"}
	aggregate, url := launch(cfg)
	p, err := telemetry.New(url+"/v1/telemetry", crt, crt, pk)
	must(err)
	in := model.CollectInput{ClusterID: "lab"}
	f, err := p.Collect(t.Context(), in)
	must(err)
	if !f.Complete || len(f.Recoveries) != 1 || *f.Recoveries[0].PendingSyncBytes != 10 || len(f.Targets) != 1 || f.Targets[0].PhysicalDevice != "ssd1" || len(f.Paths) != 3 || f.Paths[0].State != "Unknown" {
		t.Fatalf("%+v", f)
	}
	unauth, err := files.load(false)
	must(err)
	unauth.Certificates = nil
	client := http.Client{Transport: &http.Transport{TLSClientConfig: unauth}, Timeout: time.Second}
	if r, err := client.Get(url + "/v1/telemetry"); err == nil {
		r.Body.Close()
		t.Fatal("anonymous TLS connection succeeded")
	}
	t.Run("recovery-counters-and-read-probe", func(t *testing.T) {
		// Keep the complete retry sequence within the same alignment interval.
		unix := time.Now().Unix()
		alignment := 60
		for alignment < 1800 && unix%int64(alignment) > 10 {
			alignment++
		}
		start := time.Unix(unix-unix%int64(alignment), 0).UTC()
		input := strings.NewReplacer(
			"2027-01-15T07:00:00Z", start.Add(-time.Hour).Format(time.RFC3339),
			"2027-01-15T07:30:00Z", start.Add(-30*time.Minute).Format(time.RFC3339),
			"2027-01-15T08:00:00Z", start.Format(time.RFC3339),
			"2027-01-15T08:00:30Z", start.Add(5*time.Minute).Format(time.RFC3339),
			"2027-01-15T09:00:00Z", start.Add(time.Hour).Format(time.RFC3339),
		).Replace(recoveryFixture(t))
		var failure atomic.Int32
		source := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if len(r.TLS.VerifiedChains) == 0 || r.TLS.VerifiedChains[0][0].Subject.CommonName != "unit" || r.Method != http.MethodGet || r.RequestURI != "/v1/recovery-counters" || r.Header.Get("Cache-Control") == "" {
				t.Error("unexpected counter request")
				w.WriteHeader(http.StatusForbidden)
				return
			}
			raw := input
			switch failure.Load() {
			case 1:
				raw = strings.Replace(raw, "lab", "wrong", 1)
			case 2:
				http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
				return
			case 3:
				w.WriteHeader(http.StatusForbidden)
				return
			case 4:
				raw = strings.Replace(raw, `"endEpoch": "net1"`, `"endEpoch": "net2"`, 1)
			case 5:
				raw = strings.Replace(raw, `"v1"`, `"v1","dataPathHealthy":true`, 1)
			case 6:
				raw = strings.Replace(raw, `"chainVersion": "6"`, `"chainVersion": "7"`, 1)
			case 7:
				raw = strings.Replace(raw, `"startBytes": 10`, `"startBytes": 11`, 1)
			}
			w.Header().Set("Content-Type", "application/json")
			if _, err := io.WriteString(w, raw); err != nil {
				t.Error(err)
			}
		}))
		serverTLS, err := files.load(true)
		if err != nil {
			t.Fatal(err)
		}
		source.TLS = serverTLS
		source.StartTLS()
		t.Cleanup(source.Close)
		probe := probeFixture(t)
		live := cfg
		aggregateConfig := *cfg.Aggregate
		live.Aggregate = &aggregateConfig
		live.MaxAge = 180
		aggregateConfig.Probe = &probe
		aggregateConfig.RecoveryFile = ""
		aggregateConfig.Recovery = &recoveryEndpoint{Address: source.Listener.Addr().String(), TLS: files, Window: 1800, Alignment: alignment, MaxCapacityAge: 86400}
		check := func(provider telemetry.Provider, state string) {
			t.Helper()
			f, err := provider.Collect(t.Context(), in)
			pathState := state
			if state == "Healthy" {
				pathState = "Unknown"
			} // This fixture uses a buffered read.
			if err != nil || !f.Complete || len(f.Recoveries) != 1 || *f.Recoveries[0].NetworkProductionBPS != 20 ||
				*f.Recoveries[0].PendingSyncBytes != 10 || len(f.Metrics) != 2 || *f.Metrics[0].ReadBPS != 30 ||
				len(f.Paths) != 4 || f.Paths[0].State != pathState || f.Paths[1].Path != "ReadProbe" || f.Paths[1].State != state ||
				f.Paths[1].Quality.RawReference != f.Capabilities.TopologyFingerprint || !strings.Contains(f.Paths[3].Detail, `"nodeId":"1"`) {
				t.Fatalf("expected %s: %+v %v", state, f, err)
			}
		}
		run := func() (*service, telemetry.Provider) {
			t.Helper()
			s, endpoint := launch(live)
			tel, err := telemetry.New(endpoint+"/v1/telemetry", crt, crt, pk)
			if err != nil {
				t.Fatal(err)
			}
			return s, tel
		}
		liveSvc, tele := run()
		check(tele, "Healthy")
		_, restarted := run()
		check(restarted, "Healthy")
		if err := os.WriteFile(probe.File, []byte("mismatch"), 0600); err != nil {
			t.Fatal(err)
		}
		liveSvc.refresh(t.Context())
		check(tele, "Degraded")
		for i := int32(1); i <= 7; i++ {
			failure.Store(i)
			liveSvc.refresh(t.Context())
			if _, err := tele.Collect(t.Context(), in); err == nil {
				t.Fatalf("invalid response accepted or stale cache served: %d", i)
			}
		}
		failure.Store(0)
		if err := os.WriteFile(probe.File, []byte("reserved-read-probe\n"), 0600); err != nil {
			t.Fatal(err)
		}
		liveSvc.refresh(t.Context())
		check(tele, "Healthy")
	})
	write(t, root, "block/nvme0n1/wwid", "replaced")
	node.refresh(t.Context())
	aggregate.refresh(t.Context())
	if _, err := p.Collect(t.Context(), in); err == nil {
		t.Fatal("stale mapping served after replacement")
	}
}
