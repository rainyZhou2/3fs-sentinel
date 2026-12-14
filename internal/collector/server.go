package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"golang.org/x/net/netutil"
)

type service struct {
	clientCN, path string
	age, timeout   time.Duration
	logger         *slog.Logger
	collect        func(context.Context) (publication, error)
	latest         atomic.Pointer[publication]
	failures       atomic.Uint64
	attempts       atomic.Uint64
	lastDuration   atomic.Int64
}

func (p *publication) usable(now time.Time, age time.Duration) bool {
	return p != nil && len(p.data) > 0 && fresh(p.oldest, now, age) &&
		(p.expires.IsZero() || now.Before(p.expires)) && (p.windowUntil.IsZero() || now.Before(p.windowUntil))
}

func (s *service) refresh(parent context.Context) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	s.attempts.Add(1)
	result, err := s.collect(ctx)
	elapsed := time.Since(start)
	s.lastDuration.Store(elapsed.Nanoseconds())
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && !result.usable(time.Now(), s.age) {
		err = errors.New("capture expired or empty")
	}
	if err != nil {
		s.latest.Store(nil)
		s.failures.Add(1)
		s.logger.Error("collection failed", "path", s.path, "duration", elapsed, "error", err)
		return
	}
	s.latest.Store(&result)
	if result.missingNodes > 0 {
		s.logger.Warn("partial node coverage", "path", s.path, "missingNodes", result.missingNodes)
	}
	if result.probeErr != nil {
		s.logger.Warn("read probe failed", "mode", result.probe.Mode, "error", result.probeErr)
	}
	if result.counters != nil && result.counters.failed {
		s.logger.Warn("sync counters unavailable", "path", s.path)
	}
	s.logger.Info("collection published", "path", s.path, "duration", elapsed, "bytes", len(result.data), "oldest", result.oldest)
}
func (s *service) poll(ctx context.Context, interval time.Duration) {
	for ctx.Err() == nil {
		s.refresh(ctx)
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	now := time.Now()
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	peer := r.TLS.VerifiedChains[0][0]
	if peer.Subject.CommonName != s.clientCN || !now.Before(peer.NotAfter) || now.Before(peer.NotBefore) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if r.URL.RawQuery != "" || r.ContentLength != 0 || len(r.TransferEncoding) > 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	result := s.latest.Load()
	ready := result.usable(now, s.age)
	switch r.URL.Path {
	case "/healthz":
		w.WriteHeader(http.StatusOK)
	case "/metrics":
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		var gauges string
		if ready {
			gauges = fmt.Sprintf("threefsrf_collector_age_seconds %f\n", now.Sub(result.oldest).Seconds())
			if !result.expires.IsZero() {
				gauges += fmt.Sprintf("threefsrf_collector_budget_expiry_timestamp_seconds %d\n", result.expires.Unix())
			}
			if !result.windowEnd.IsZero() {
				gauges += fmt.Sprintf("threefsrf_collector_window_end_timestamp_seconds %d\n", result.windowEnd.Unix())
			}
			if s.path == "/v1/telemetry" {
				gauges += fmt.Sprintf("threefsrf_collector_syncing_targets %d\n", result.syncing)
				gauges += fmt.Sprintf("threefsrf_collector_missing_nodes %d\n", result.missingNodes)
				if p := result.probe; p != nil {
					success := 0
					if *p.Healthy {
						success = 1
					}
					gauges += fmt.Sprintf("threefsrf_collector_read_probe_success %d\n", success)
				}
				if result.counters != nil {
					gauges += result.counters.metrics(now, s.age)
				}
			}
		}
		if _, err := fmt.Fprintf(w, "threefsrf_collector_attempts_total %d\nthreefsrf_collector_failures_total %d\nthreefsrf_collector_duration_seconds %f\n%s", s.attempts.Load(), s.failures.Load(), time.Duration(s.lastDuration.Load()).Seconds(), gauges); err != nil {
			s.logger.Warn("write metrics failed", "error", err)
		}
	case "/readyz", s.path:
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/readyz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write(result.data); err != nil {
			s.logger.Warn("write telemetry failed", "error", err)
		}
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (c config) newService(logger *slog.Logger, sysfs string) (*service, error) {
	s := &service{clientCN: c.ClientCN, logger: logger.With("cluster", c.Cluster), age: time.Duration(c.MaxAge) * time.Second, timeout: time.Duration(c.Timeout) * time.Second}
	if c.Node != nil {
		s.path = "/v1/node"
		sampler := sampler{root: sysfs, node: *c.Node, cluster: c.Cluster, maxAge: s.age}
		s.collect = func(ctx context.Context) (publication, error) {
			report, err := sampler.read(ctx, time.Now())
			if err != nil {
				return publication{}, err
			}
			data, err := json.Marshal(report)
			return publication{data: data, oldest: report.Observed}, err
		}
	} else if c.Meter != nil {
		s.path = "/v1/recovery-counters"
		m := meter{cfg: *c.Meter, cluster: c.Cluster, age: s.age}
		s.collect = func(ctx context.Context) (publication, error) {
			return m.collect(ctx, time.Now().UTC())
		}
	} else {
		a, err := c.aggregator()
		if err != nil {
			return nil, err
		}
		s.path = "/v1/telemetry"
		s.collect = a.collect
	}
	return s, nil
}

func Run(ctx context.Context, path string, logger *slog.Logger) error {
	data, err := readFile(path, 1<<20, false)
	if err != nil {
		return err
	}
	var c config
	if err := decode(data, &c); err != nil {
		return err
	}
	if err := c.validate(); err != nil {
		return err
	}
	secure, err := c.TLS.load(true)
	if err != nil {
		return err
	}
	s, err := c.newService(logger, "/sys")
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return err
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	server := &http.Server{
		TLSConfig: secure, Handler: s, Protocols: protocols,
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 10 * time.Second,
		MaxHeaderBytes: 16384, ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	server.SetKeepAlivesEnabled(false)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan struct{})
	go func() { defer close(stopped); s.poll(ctx, time.Duration(c.Interval)*time.Second) }()
	done := make(chan error, 1)
	go func() { done <- server.ServeTLS(netutil.LimitListener(listener, 32), "", "") }()
	select {
	case err = <-done:
		cancel()
	case <-ctx.Done():
		deadline, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err = server.Shutdown(deadline); err != nil {
			err = errors.Join(err, server.Close())
		}
		if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
	}
	select {
	case <-stopped:
		return err
	case <-time.After(5 * time.Second):
		return errors.Join(err, errors.New("collector did not stop before deadline"))
	}
}
