package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	gatewayclient "github.com/3fsrf/3fs-reliability-fabric/internal/gateway/client"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/admin"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
)

type aggregator struct {
	history        progressHistory
	cfg            aggregateConfig
	client         *http.Client
	recoveryClient *http.Client
	provider       admin.Provider
	age            time.Duration
	probe          *fileProbe
}

func collectorClient(files tlsFiles) (*http.Client, error) {
	transport, err := files.load(false)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: transport, DisableKeepAlives: true,
			MaxResponseHeaderBytes: 16384, DisableCompression: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

func (c config) aggregator() (*aggregator, error) {
	cfg := *c.Aggregate
	client, err := collectorClient(cfg.TLS)
	if err != nil {
		return nil, err
	}
	provider := admin.Provider{ClusterID: c.Cluster, Timeout: time.Duration(c.Timeout) * time.Second, Dial: dial}
	for _, g := range cfg.Gateways {
		if _, err := g.TLS.load(false); err != nil {
			return nil, err
		}
		provider.Endpoints = append(provider.Endpoints, admin.Endpoint{Address: g.Address, ServerName: g.ServerName, CAFile: g.TLS.CA, CertFile: g.TLS.Cert, KeyFile: g.TLS.Key})
	}
	a := &aggregator{cfg: cfg, client: client, provider: provider, age: time.Duration(c.MaxAge) * time.Second}
	if cfg.Probe != nil {
		a.probe = &fileProbe{cfg: *cfg.Probe, read: cfg.Probe.verify}
	}
	if cfg.Recovery != nil {
		a.recoveryClient, err = collectorClient(cfg.Recovery.TLS)
		if err != nil {
			return nil, err
		}
	}
	return a, nil
}

// Share a hard limit across all table selectors on this gateway connection.
type limitedGateway struct {
	*gatewayclient.Client
	remaining atomic.Int64
}

func dial(ctx context.Context, e admin.Endpoint) (admin.Client, error) {
	c, err := gatewayclient.Dial(ctx, e.Address, e.CAFile, e.CertFile, e.KeyFile, e.ServerName)
	if err != nil {
		return nil, err
	}
	g := &limitedGateway{Client: c}
	g.remaining.Store(128 << 20)
	return g, nil
}
func (g *limitedGateway) Stream(ctx context.Context, method string, request *gatewayv1.QueryRequest) (io.ReadCloser, error) {
	s, err := g.Client.Stream(ctx, method, request)
	if err != nil {
		return nil, err
	}
	return boundedStream{s, &g.remaining}, nil
}

type boundedStream struct {
	io.ReadCloser
	remaining *atomic.Int64
}

func (s boundedStream) Read(p []byte) (int, error) {
	n, err := s.ReadCloser.Read(p)
	if s.remaining.Add(-int64(n)) < 0 {
		return 0, errors.New("gateway input limit exceeded")
	}
	return n, err
}

func getJSON(ctx context.Context, client *http.Client, address, path string, limit int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+address+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Cache-Control", "no-store, no-cache")
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP response status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read collector response: %w", err)
	}
	if int64(len(raw)) > limit {
		return nil, errors.New("invalid response size")
	}
	return raw, nil
}
func (a *aggregator) node(ctx context.Context, n endpoint) (nodeReport, error) {
	raw, err := getJSON(ctx, a.client, n.Address, "/v1/node", 128<<10)
	if err != nil {
		return nodeReport{}, err
	}
	var report nodeReport
	if err := decode(raw, &report); err != nil || report.Node.ID != n.ID || len(report.Devices) > 128 {
		return nodeReport{}, errors.New("invalid node response")
	}
	return report, nil
}

// A remote TLS alert is also wrapped in net.OpError. Only explicit
// transport failures may preserve the other nodes' observations.
func outageReason(err error) string {
	var op *net.OpError
	if errors.As(err, &op) && op.Op != "dial" && op.Op != "read" && op.Op != "write" {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, syscall.ETIMEDOUT) {
		return model.NodeTimeout
	}
	if op != nil && (errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE)) {
		return model.NodeUnreachable
	}
	return ""
}

type nodeRejection struct {
	id    string
	cause error
}

func (e *nodeRejection) Error() string {
	return "node " + e.id + " rejected: identity, protocol or report validation failed"
}
func (e *nodeRejection) Unwrap() error { return e.cause }

func (a *aggregator) readNodes(ctx context.Context) ([]nodeReport, []telemetry.NodeGap, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	nodes := make([]nodeReport, len(a.cfg.Nodes))
	gaps := make([]telemetry.NodeGap, len(nodes))
	const parallel = 8
	timeout := 5 * time.Second
	if end, ok := ctx.Deadline(); ok && len(nodes) > 0 {
		// Budget for every batch, then leave time for the independent feed and publication.
		batches := (len(nodes) + parallel - 1) / parallel
		timeout = min(timeout, time.Until(end)/time.Duration(2*batches))
	}
	var wg sync.WaitGroup
	var cursor atomic.Int64
	for range min(parallel, len(nodes)) {
		wg.Go(func() {
			for ctx.Err() == nil {
				i := int(cursor.Add(1) - 1)
				if i >= len(nodes) {
					return
				}
				n := a.cfg.Nodes[i]
				attempt, stop := context.WithTimeout(ctx, timeout)
				report, err := a.node(attempt, n)
				stop()
				if err != nil {
					reason := outageReason(err)
					if reason == "" {
						cancel(&nodeRejection{id: n.ID, cause: err})
						return
					}
					gaps[i] = telemetry.NodeGap{ID: n.ID, Reason: reason, Observed: time.Now().UTC()}
					continue
				}
				nodes[i] = report
			}
		})
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, nil, err
	}
	reports, missing := nodes[:0], gaps[:0]
	for i := range nodes {
		if gaps[i].ID != "" {
			missing = append(missing, gaps[i])
		} else {
			reports = append(reports, nodes[i])
		}
	}
	return reports, missing, nil
}

func (a *aggregator) collect(ctx context.Context) (publication, error) {
	cluster := a.provider.ClusterID
	routing, err := a.provider.Collect(ctx, model.CollectInput{ClusterID: cluster})
	if err != nil || !routing.Complete {
		return publication{}, errors.New("3FS gateway capture unavailable or inconsistent")
	}
	nodes, gaps, err := a.readNodes(ctx)
	if err != nil {
		return publication{}, err
	}
	var input observations
	if a.cfg.Recovery != nil {
		input, err = a.cfg.Recovery.collect(ctx, a.recoveryClient, cluster, routing.Capabilities.TopologyFingerprint, a.age)
		if err != nil {
			return publication{}, err
		}
	}
	if a.cfg.RecoveryFile != "" {
		input.file, err = readFile(a.cfg.RecoveryFile, 8<<20, false)
		if err != nil {
			return publication{}, fmt.Errorf("read recovery source: %w", err)
		}
	}
	if a.probe != nil {
		input.probe, input.probeErr = a.probe.run(ctx)
	}
	input.gaps = gaps
	result, err := a.history.combine(cluster, routing, nodes, input, time.Now().UTC(), a.age)
	if err != nil || a.cfg.Counters == nil {
		return result, err
	}
	// Reserve half the remaining poll budget for publication. Native gauges
	// are supplementary and never supply bytes or veto a valid v1 report.
	budget := 5 * time.Second
	if end, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(end)/2)
	}
	query, stop := context.WithTimeout(ctx, budget)
	defer stop()
	gauge, err := a.cfg.Counters.read(query, routing, a.age)
	if err != nil {
		gauge = syncGauge{failed: true}
	}
	result.counters = &gauge
	return result, nil
}
