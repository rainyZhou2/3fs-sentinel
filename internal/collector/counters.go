package collector

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/ClickHouse/clickhouse-go/v2"
)

type syncCounters struct {
	Address      string   `json:"address"`
	TLS          tlsFiles `json:"tls"`
	User         string   `json:"user"`
	PasswordFile string   `json:"passwordFile"`
}

type counterRow struct {
	at                  time.Time
	host, pod, instance string
	value               int64
}
type syncGauge struct {
	failed    bool
	sources   int
	remaining uint64
	oldest    time.Time
}

func (g syncGauge) metrics(now time.Time, age time.Duration) string {
	if g.failed {
		return "threefsrf_collector_sync_query_success 0\n"
	}
	out := "threefsrf_collector_sync_query_success 1\n"
	if g.sources > 0 && fresh(g.oldest, now, age) {
		out += fmt.Sprintf("threefsrf_collector_sync_sources_observed %d\nthreefsrf_collector_remaining_chunk_operations %d\n", g.sources, g.remaining)
	}
	return out
}

// The e23f2af gauge carries a StrongType-formatted target and version but no
// chain ID. A shared target may be ambiguous even when only one chain is syncing.
func matchCounters(routing model.Fragment, rows []counterRow, now time.Time, age time.Duration) (syncGauge, error) {
	latest := map[string]counterRow{}
	seen := map[struct {
		instance string
		second   int64
	}]bool{}
	for _, r := range rows {
		if !fresh(r.at, now, age) || r.value < 0 || len(r.instance) > 128 || r.instance == "" {
			return syncGauge{}, errors.New("invalid sync gauge")
		}
		key := struct {
			instance string
			second   int64
		}{r.instance, r.at.Unix()}
		prev, ok := latest[r.instance]
		if seen[key] || ok && (prev.host != r.host || prev.pod != r.pod) {
			return syncGauge{}, errors.New("ambiguous sync gauge")
		}
		seen[key] = true
		if !ok || r.at.After(prev.at) {
			latest[r.instance] = r
		}
	}
	if len(latest) == 0 {
		return syncGauge{}, nil
	}
	state := make(map[string]model.ServingState, len(routing.Targets))
	for _, t := range routing.Targets {
		state[t.ID] = t.State
	}
	matches := map[string]int{}
	active := map[string]bool{}
	for _, c := range routing.Chains {
		syncing := false
		for _, id := range c.OrderedTargetIDs {
			syncing = syncing || state[id] == model.Syncing
		}
		for _, id := range c.OrderedTargetIDs {
			if state[id] != model.Serving {
				continue
			}
			key := "TargetId(" + id + ")-ChainVersion(" + c.Version + ")"
			if _, ok := latest[key]; ok {
				matches[key]++
				active[key] = syncing
			}
		}
	}
	var g syncGauge
	for key, r := range latest {
		if matches[key] != 1 || !active[key] {
			continue
		}
		if math.MaxUint64-g.remaining < uint64(r.value) {
			return syncGauge{}, errors.New("sync gauge overflow")
		}
		g.remaining += uint64(r.value)
		g.sources++
		if g.oldest.IsZero() || r.at.Before(g.oldest) {
			g.oldest = r.at
		}
	}
	return g, nil
}

const syncQuery = `SELECT TIMESTAMP, host, pod, instance, val FROM 3fs.counters
WHERE metricName = 'storage.syncing.remaining_chunks_count' AND TIMESTAMP > ? AND TIMESTAMP <= ?
LIMIT 65537 SETTINGS readonly=1, max_execution_time=4, max_rows_to_read=1000000,
max_bytes_to_read=134217728, max_result_bytes=8388608, max_memory_usage=134217728`

func (s syncCounters) read(ctx context.Context, a model.Fragment, age time.Duration) (g syncGauge, err error) {
	cfg, err := s.TLS.load(false)
	if err != nil {
		return g, err
	}
	cfg.ServerName, _, err = net.SplitHostPort(s.Address)
	if err != nil {
		return g, err
	}
	raw, err := readFile(s.PasswordFile, 4096, true)
	if err != nil {
		return g, err
	}
	password := strings.TrimSuffix(strings.TrimSuffix(string(raw), "\n"), "\r")
	if password == "" || strings.ContainsAny(password, "\n\r\x00") {
		return g, errors.New("invalid credential file")
	}
	db := clickhouse.OpenDB(&clickhouse.Options{
		Addr: []string{s.Address}, TLS: cfg, Auth: clickhouse.Auth{Database: "3fs", Username: s.User, Password: password},
		DialTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, MaxOpenConns: 1, MaxIdleConns: 1,
	})
	defer func() { err = errors.Join(err, db.Close()) }()
	now := time.Now().UTC()
	rows, err := db.QueryContext(ctx, syncQuery, now.Add(-age), now)
	if err != nil {
		return g, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	var values []counterRow
	for rows.Next() {
		if len(values) >= 65536 {
			return g, errors.New("sync row limit")
		}
		var r counterRow
		if err := rows.Scan(&r.at, &r.host, &r.pod, &r.instance, &r.value); err != nil {
			return g, err
		}
		values = append(values, r)
	}
	if err := rows.Err(); err != nil {
		return g, err
	}
	return matchCounters(a, values, now, age)
}
