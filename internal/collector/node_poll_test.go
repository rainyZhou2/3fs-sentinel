package collector

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type nodeTransport func(*http.Request) (*http.Response, error)

func (f nodeTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestIndependentNodeRequestBudgets(t *testing.T) {
	a := aggregator{cfg: aggregateConfig{Nodes: []endpoint{{ID: "a", Address: "a:1"}, {ID: "b", Address: "b:2"}}}}
	a.client = &http.Client{Transport: nodeTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "a:1" {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"placement":{"id":"b"}}`))}, nil
	})}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	n, g, err := a.readNodes(ctx)
	if err != nil || len(n) != 1 || n[0].Node.ID != "b" || len(g) != 1 || g[0].ID != "a" || g[0].Reason != model.NodeTimeout || ctx.Err() != nil {
		t.Fatal(n, g, err, ctx.Err())
	}
	cancel()
	if _, _, err := a.readNodes(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	a.client.Transport = nodeTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	if _, _, err := a.readNodes(t.Context()); err == nil {
		t.Fatal("authorization failure accepted as missing evidence")
	}
}

func TestNodeOutageRequiresTransportEvidence(t *testing.T) {
	for _, test := range []struct {
		err  error
		want string
	}{
		{&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, model.NodeUnreachable},
		{&net.OpError{Op: "dial", Err: syscall.EHOSTUNREACH}, model.NodeUnreachable},
		{&net.OpError{Op: "read", Err: syscall.ECONNRESET}, model.NodeUnreachable},
		{&net.OpError{Op: "dial", Err: syscall.ETIMEDOUT}, model.NodeTimeout},
		{&net.OpError{Op: "remote error", Err: errors.New("untrusted certificate")}, ""},
		{&net.OpError{Op: "remote error", Err: syscall.ECONNRESET}, ""},
		{&net.OpError{Op: "read", Err: errors.New("unrecognized protocol")}, ""},
		{&net.OpError{Op: "dial", Err: syscall.EACCES}, ""},
		{io.EOF, ""},
		{io.ErrUnexpectedEOF, ""},
		{context.Canceled, ""},
	} {
		if got := outageReason(test.err); got != test.want {
			t.Errorf("%v was classified as %q", test.err, got)
		}
	}
}
