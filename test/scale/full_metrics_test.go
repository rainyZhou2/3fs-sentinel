package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/clickhouse"
	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

const counterInstance = `["","one","","","","","",""]`

func expectedInstances(aliases map[string]string) map[string][]string {
	instances := []string{fmt.Sprintf("%x", sha256.Sum256([]byte(counterInstance)))}
	expected := make(map[string][]string, len(aliases))
	for tag := range aliases {
		expected[tag] = instances
	}
	return expected
}

func counterEnd() time.Time { return epoch().Truncate(time.Minute) }

// The fixture replaces only the SQL transport. Rows are generated on demand
// from the actual bound tag list and time window of each query.
type counterSource struct {
	mode                      string
	end                       time.Time
	both                      chan struct{}
	calls, active, peak, rows atomic.Int64
}

func (s *counterSource) Driver() driver.Driver                        { return s }
func (s *counterSource) Open(string) (driver.Conn, error)             { return counterConn{s}, nil }
func (s *counterSource) Connect(context.Context) (driver.Conn, error) { return s.Open("") }

type counterConn struct{ source *counterSource }

func (counterConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unexpected Prepare") }
func (counterConn) Close() error                        { return nil }
func (counterConn) Begin() (driver.Tx, error)           { return nil, errors.New("unexpected transaction") }

func (c counterConn) QueryContext(ctx context.Context, statement string, args []driver.NamedValue) (driver.Rows, error) {
	s := c.source
	n := s.active.Add(1)
	defer s.active.Add(-1)
	for prior := s.peak.Load(); n > prior && !s.peak.CompareAndSwap(prior, n); prior = s.peak.Load() {
	}
	call := s.calls.Add(1)
	end := s.end
	if end.IsZero() {
		end = counterEnd()
	}
	if !strings.Contains(statement, "TIMESTAMP >= ? AND TIMESTAMP <= ?") || !strings.Contains(statement, "FROM 3fs.counters") || !strings.Contains(statement, "readonly=1") || len(args) < 5 || len(args) > 2052 || args[0].Value != "r" || args[1].Value != "w" || !args[len(args)-1].Value.(time.Time).Equal(end) || !args[len(args)-2].Value.(time.Time).Equal(end.Add(-30*time.Minute)) {
		return nil, errors.New("unbound counter query")
	}
	if s.both != nil && call <= 2 {
		if call == 2 {
			close(s.both)
		}
		select {
		case <-s.both:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if s.mode == "error" {
			if call == 2 {
				return nil, errors.New("failed shard")
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	rows := &counterRows{source: s, tags: args[2 : len(args)-2]}
	for i := range rows.stamps {
		rows.stamps[i] = end.Add(time.Duration(i-30) * time.Minute)
	}
	return rows, nil
}

type counterRows struct {
	source *counterSource
	tags   []driver.NamedValue
	stamps [31]driver.Value
	index  int
}

func (*counterRows) Columns() []string {
	return []string{"TIMESTAMP", "metricName", "tag", "instance", "val"}
}
func (r *counterRows) Close() error { r.source.rows.Add(int64(r.index)); return nil }
func (r *counterRows) Next(dst []driver.Value) error {
	if r.index == len(r.tags)*62 {
		return io.EOF
	}
	ts, tag := r.index%31, r.tags[r.index/62].Value
	mode := r.source.mode
	if mode == "missing" && tag == "tag-004096" {
		return io.EOF
	}
	dst[0], dst[1], dst[2], dst[3], dst[4] = r.stamps[ts], "r", tag, counterInstance, int64(ts*60)
	if r.index%62 >= 31 {
		dst[1], dst[4] = "w", int64(ts*120)
	}
	if mode == "reset" && tag == "tag-004096" && ts == 25 {
		dst[4] = int64(0)
	}
	switch mode {
	case "series":
		dst[3] = strconv.Itoa(r.index)
	case "zero":
		dst[4] = int64(0)
	case "stream-error":
		if r.index == 61 {
			return io.ErrUnexpectedEOF
		}
	case "late":
		dst[0] = counterEnd().Add(time.Second)
	case "foreign":
		dst[2] = "unbound"
	case "oversized":
		dst[3] = strings.Repeat("i", 2049)
	}
	r.index++
	return nil
}

func (s *counterSource) provider(cfg clickhouse.Config) clickhouse.Provider {
	return clickhouse.Provider{Config: cfg, Now: epoch, OpenDB: func(string) (*sql.DB, error) { return sql.OpenDB(s), nil }}
}

func TestCounterUnixAlignment(t *testing.T) {
	cfg := clickhouse.Config{DSN: "test", ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{"one": "1"}, MaxGap: 7 * time.Second}
	end := time.Unix(epoch().Unix()-epoch().Unix()%7, 0).UTC()
	source := &counterSource{end: end}
	f, err := source.provider(cfg).Collect(t.Context(), model.CollectInput{})
	if err != nil || !f.ObservedAt.Equal(end) || len(f.Metrics) != 1 || !f.Metrics[0].WindowEnd.Equal(end) {
		t.Fatal("7-second counter window not aligned with recovery source", err, f.ObservedAt, end)
	}
}

func TestCaptureCrossesAlignment(t *testing.T) {
	cfg := clickhouse.Config{DSN: "test", ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{"one": "1"}}
	cfg.ExpectedInstanceHashes = expectedInstances(cfg.TargetAliases)
	p := (&counterSource{}).provider(cfg)
	calls := 0
	p.Now = func() time.Time {
		calls++
		if calls == 1 {
			return counterEnd().Add(59 * time.Second)
		}
		return counterEnd().Add(time.Minute)
	}
	if f, err := p.Collect(t.Context(), model.CollectInput{}); err == nil || f.Complete || len(f.Metrics) != 0 || !strings.Contains(err.Error(), "crossed") {
		t.Fatal(f, err)
	}
}

func TestCounterBatches(t *testing.T) {
	cfg := clickhouse.Config{DSN: "test", ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{}, MaxTotalRows: 400000, MaxConcurrent: 2, Timeout: 5 * time.Second}
	for i := range 4097 {
		cfg.TargetAliases[fmt.Sprintf("tag-%06d", i)] = "shared"
	}
	cfg.ExpectedInstanceHashes = expectedInstances(cfg.TargetAliases)
	for _, mode := range []string{"parallel", "error", "missing", "reset", "foreign", "oversized", "budget", "cancelled", "series", "stream-error", "late", "zero"} {
		t.Run(mode, func(t *testing.T) {
			source := &counterSource{mode: mode, both: make(chan struct{})}
			config := cfg
			if mode == "budget" {
				config.MaxTotalRows = 300
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "cancelled" {
				cancel()
			}
			fragment, err := source.provider(config).Collect(ctx, model.CollectInput{ClusterID: "scale"})
			if source.active.Load() != 0 || source.peak.Load() > 2 {
				t.Fatal("worker limit exceeded or leaked")
			}
			switch mode {
			case "parallel":
				if err != nil || source.peak.Load() != 2 || source.calls.Load() != 3 || !fragment.Complete || len(fragment.Metrics) != 1 || *fragment.Metrics[0].ReadBPS != 4097 || *fragment.Metrics[0].WriteBPS != 8194 {
					t.Fatal("incomplete reduction", err, source.calls.Load())
				}
			case "zero":
				if err != nil || !fragment.Complete || len(fragment.Metrics) != 1 || fragment.Metrics[0].ReadBPS == nil || fragment.Metrics[0].WriteBPS == nil || *fragment.Metrics[0].ReadBPS != 0 || *fragment.Metrics[0].WriteBPS != 0 {
					t.Fatal("measured zero lost", err)
				}
			case "missing", "reset":
				if err != nil || fragment.Complete || len(fragment.Missing) == 0 || len(fragment.Metrics) != 1 || fragment.Metrics[0].ReadBPS != nil || fragment.Metrics[0].WriteBPS != nil {
					t.Fatal("partial scope reported available", err)
				}
			default:
				if err == nil || len(fragment.Metrics) > 0 || fragment.Complete {
					t.Fatal("invalid batch yielded a partial result")
				}
				if mode == "error" && (!strings.Contains(err.Error(), "failed shard") || source.calls.Load() != 2) {
					t.Fatal(err, source.calls.Load())
				}
				if mode == "stream-error" && !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatal(err)
				}
				if mode == "series" && !strings.Contains(err.Error(), "series budget") {
					t.Fatal(err)
				}
				if mode == "cancelled" && (!errors.Is(err, context.Canceled) || source.calls.Load() != 0) {
					t.Fatal(err)
				}
			}
		})
	}
}

type fullAdmin struct{ shape }

func (a fullAdmin) Collect(ctx context.Context, in model.CollectInput) (model.Fragment, error) {
	f, err := a.shape.Collect(ctx, in)
	if err != nil {
		return model.Fragment{}, err
	}
	f.Metrics = f.Metrics[:len(f.Targets)]
	for i := range f.Metrics {
		m := &f.Metrics[i]
		m.WindowEnd = counterEnd()
		m.WindowStart = counterEnd().Add(-30 * time.Minute)
		m.SchemaVersion, m.Aggregation = "3fs-counters-v1", "counter_delta_per_second_sum"
		m.ReadBPS, m.WriteBPS = nil, nil
	}
	return f, nil
}

func fullConfig(ctx context.Context, a fullAdmin) (clickhouse.Config, error) {
	f, err := a.Collect(ctx, model.CollectInput{})
	if err != nil {
		return clickhouse.Config{}, err
	}
	inventory := clickhouse.FileConfig{
		ReadMetric: "r", WriteMetric: "w", MaxTotalRows: 24_000_000, Timeout: 2 * time.Minute, MaxConcurrent: 4,
		TargetAliases: make(map[string]string, len(f.Chains)*3), TagChains: make(map[string]string, len(f.Chains)*3),
	}
	for _, chain := range f.Chains {
		for _, id := range chain.OrderedTargetIDs {
			tag := fmt.Sprintf("tag-%06d", len(inventory.TargetAliases))
			inventory.TargetAliases[tag] = id
			inventory.TagChains[tag] = chain.ID
		}
	}
	inventory.ExpectedInstanceHashes = expectedInstances(inventory.TargetAliases)
	raw, err := json.Marshal(inventory)
	if err != nil {
		return clickhouse.Config{}, err
	}
	root, parts, err := clickhouse.SplitConfig(ctx, raw)
	if err != nil {
		return clickhouse.Config{}, err
	}
	return clickhouse.LoadConfigWithShards(ctx, root, "test", func(_ context.Context, name string) ([]byte, error) { return parts[name], nil })
}

func captureFull(t testing.TB, a fullAdmin) (*model.ClusterSnapshot, artifact.Manifest) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cfg, err := fullConfig(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	source := &counterSource{}
	s, err := (snapshot.Builder{Providers: []provider.Provider{a, source.provider(cfg)}, MaxConcurrent: 2, Timeout: 2 * time.Minute, Now: epoch}).Build(ctx, "scale")
	if err != nil {
		t.Fatal(err)
	}
	if !s.Quality.Complete || len(s.Metrics) != 3*a.Chains+len(s.Targets) || source.rows.Load() != int64(186*a.Chains) {
		t.Fatal("incomplete capture", len(s.MissingData), len(s.Metrics), source.rows.Load())
	}
	dir := filepath.Join(t.TempDir(), "snapshot")
	m, err := artifact.WriteSnapshot(dir, s)
	if err != nil {
		t.Fatal(err)
	}
	restored, read, err := artifact.ReadSnapshot(dir, artifact.DefaultLimits())
	if err != nil || m.ContentHash != read.ContentHash {
		t.Fatal("artifact integrity", err)
	}
	g, err := graph.Build(restored)
	if err != nil {
		t.Fatal(err)
	}
	positions, usable, err := g.PositionCoverage(ctx, model.DefaultPolicy("scale"))
	if err != nil || positions != 3*a.Chains || usable != positions {
		t.Fatal(positions, usable, err)
	}
	for _, c := range restored.Chains {
		for _, id := range c.OrderedTargetIDs {
			row, ok := g.MetricsForChainTarget(c.ID, id)
			if !ok || !row.ClickHouseCounter() || row.ChainID != c.ID || *row.ReadBPS != 1 || *row.WriteBPS != 2 {
				t.Fatal("unmeasured position", c.ID, id)
			}
		}
	}
	if b, ok := t.(*testing.B); ok {
		var usage syscall.Rusage
		if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
			b.Fatal(err)
		}
		if runtime.GOOS == "linux" {
			usage.Maxrss *= 1024
		}
		var sectionBytes int64
		var sectionRows uint64
		for _, section := range m.Sections {
			sectionBytes += section.Bytes
			sectionRows += section.Rows
		}
		b.ReportMetric(float64(sectionBytes), "sectionBytes/op")
		b.ReportMetric(float64(sectionRows), "sectionRows/op")
		b.ReportMetric(float64(usage.Maxrss), "peakRSS-B")
		b.ReportMetric(float64(usable), "usable/op")
		b.ReportMetric(float64(source.rows.Load()), "rows/op")
		b.ReportMetric(float64(source.calls.Load()), "queries/op")
	}
	return restored, m
}

func TestFullMetrics(t *testing.T) {
	captureFull(t, fullAdmin{shape{Nodes: 8, Chains: 1024, Workloads: 12}})
}
func BenchmarkClickHouseFullCoverage(b *testing.B) {
	b.ReportAllocs()
	for range b.N {
		captureFull(b, fullAdmin{shape{Nodes: 128, Chains: 100000, Workloads: 5000}})
	}
}
