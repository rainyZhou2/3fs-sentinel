//go:build integration

package collector

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
)

func TestAuditClientRejected(t *testing.T) {
	files, _, _ := collectorTLSFixture(t, t.TempDir())
	serverConfig, err := files.load(true)
	if err != nil {
		t.Fatal(err)
	}
	other, _, _ := collectorTLSFixture(t, t.TempDir())
	other.CA = files.CA
	client, err := collectorClient(other)
	if err != nil {
		t.Fatal(err)
	}

	// Aggregator trusts the node. The node has not yet adopted the rotated client CA.
	c, s := net.Pipe()
	defer c.Close()
	defer s.Close()
	deadline := time.Now().Add(3 * time.Second)
	if err := s.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := c.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	srv := tls.Server(s, serverConfig)
	done := make(chan error, 1)
	go func() { done <- srv.Handshake(); s.Close() }()
	tr := client.Transport.(*http.Transport)
	tr.DialContext = func(context.Context, string, string) (net.Conn, error) { return c, nil }
	received := make(chan error, 1)
	client.Transport = nodeTransport(func(r *http.Request) (*http.Response, error) {
		resp, err := tr.RoundTrip(r)
		received <- err
		return resp, err
	})
	a := aggregator{cfg: aggregateConfig{Nodes: []endpoint{{ID: "1", Address: "127.0.0.1:9461"}}}, client: client}
	_, gaps, err := a.readNodes(t.Context())
	authErr := <-received
	t.Logf("server rejected identity: %v, client error %T %v", <-done, authErr, authErr)
	var op *net.OpError
	if !errors.As(authErr, &op) || op.Op != "remote error" {
		t.Fatal(authErr)
	}
	if err == nil || len(gaps) != 0 || strings.Contains(err.Error(), "127.0.0.1") || !errors.Is(err, authErr) {
		t.Errorf("mTLS identity rejection yielded gap=%+v, error=%v", gaps, err)
	}
}
func TestAuditCrossAlignment(t *testing.T) {
	cfg := meterFixture(t)
	raw, err := os.ReadFile(cfg.Meter.Directory + "/" + budgetFile)
	if err != nil {
		t.Fatal(err)
	}
	write(t, cfg.Meter.Directory, budgetFile, strings.Replace(string(raw), "08:00:30", "09:00:00", 1))
	m := meter{cfg: *cfg.Meter, age: 120 * time.Second, cluster: cfg.Cluster}
	first := observed.Add(59 * time.Second)
	next := observed.Add(61 * time.Second)
	meterOut, err := m.collect(t.Context(), first)
	if err != nil {
		t.Fatal(err)
	}
	ep := recoveryEndpoint{Window: 1800, Alignment: 60, MaxCapacityAge: 86400}
	routing := adminData()
	input, err := ep.convert(meterOut.data, "lab", routing.Capabilities.TopologyFingerprint, first, m.age)
	if err != nil {
		t.Fatal(err)
	}
	root, n := sysFixture(t)
	node, err := (&sampler{root: root, node: n, cluster: "lab"}).read(t.Context(), observed)
	if err != nil {
		t.Fatal(err)
	}
	result, err := new(progressHistory).combine("lab", routing, []nodeReport{node}, input, first, m.age)
	if err != nil {
		t.Fatal(err)
	}
	var wire telemetry.Report
	if err := decode(result.data, &wire); err != nil {
		t.Fatal(err)
	}
	_, f, err := wire.Encode(next)
	t.Logf("meter usable=%t aggregate usable=%t downstream complete=%t err=%v aggregate deadline=%s", meterOut.usable(next, m.age), result.usable(next, m.age), f.Complete, err, result.windowUntil)
	boundary := observed.Add(time.Minute)
	if _, _, err := wire.Encode(first); err != nil || !result.usable(first, m.age) || !result.windowEnd.Equal(observed) || !result.windowUntil.Equal(boundary) || !result.expires.Equal(boundary) {
		t.Fatal("lost current meter validity", result.expires, err)
	}
	if _, _, err := wire.Encode(boundary); err == nil {
		t.Error("expired telemetry accepted at boundary")
	}
	if _, err := ep.convert(meterOut.data, "lab", routing.Capabilities.TopologyFingerprint, boundary, m.age); err == nil {
		t.Error("accepted at boundary")
	}
	if _, err := new(progressHistory).combine("lab", routing, []nodeReport{node}, input, boundary, m.age); err == nil {
		t.Error("expiry during aggregation ignored")
	}
	if result.usable(next, m.age) || result.usable(boundary, m.age) || err == nil || f.Complete {
		t.Error("aggregate publishes previous window after meter has expired it")
	}
	if _, err = ep.convert(meterOut.data, "lab", routing.Capabilities.TopologyFingerprint, next, m.age); err == nil {
		t.Error("cross-boundary reply accepted")
	}
}
