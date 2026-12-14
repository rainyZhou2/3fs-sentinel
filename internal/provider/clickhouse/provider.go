package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	_ "github.com/ClickHouse/clickhouse-go/v2"
)

type Config struct {
	DSN                     string
	ReadMetric, WriteMetric string
	TargetAliases           map[string]string
	TargetChains, TagChains map[string]string
	Window                  time.Duration
	MaxRows                 uint64
	Timeout                 time.Duration
	MaxConcurrent           int
	MaxGap                  time.Duration
}
type Provider struct{ Config Config }

func (p Provider) Name() string { return "clickhouse" }
func (p Provider) Capabilities(context.Context) (model.CapabilitySet, error) {
	return model.CapabilitySet{SupportedRPCs: []string{"target-io-v1"}}, nil
}
func (p Provider) Collect(ctx context.Context, input model.CollectInput) (model.Fragment, error) {
	if err := p.Config.validate(); err != nil {
		return model.Fragment{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, p.Config.Timeout)
	defer cancel()
	database, err := sql.Open("clickhouse", p.Config.DSN)
	if err != nil {
		return model.Fragment{}, err
	}
	defer database.Close()
	database.SetMaxOpenConns(max(1, p.Config.MaxConcurrent))
	database.SetMaxIdleConns(1)
	database.SetConnMaxLifetime(5 * time.Minute)
	if err := database.PingContext(ctx); err != nil {
		return model.Fragment{}, fmt.Errorf("ClickHouse ping: %w", err)
	}
	end := time.Now().UTC().Truncate(min(time.Minute, p.Config.MaxGap))
	start := end.Add(-p.Config.Window)
	queries, err := p.Config.queries(start, end)
	if err != nil {
		return model.Fragment{}, err
	}
	a := newCounters(p.Config, start, end)
	for _, q := range queries {
		if err := a.collectBatch(ctx, database, q); err != nil {
			return model.Fragment{}, err
		}
	}
	return a.result(), nil
}

type counterBatch struct {
	sql  string
	args []any
	rows uint64
	tags []string
}

func (a *counters) collectBatch(ctx context.Context, db *sql.DB, q counterBatch) (err error) {
	rows, err := db.QueryContext(ctx, q.sql, q.args...)
	if err != nil {
		return fmt.Errorf("fixed ClickHouse query target-io-v1: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	var count uint64
	for rows.Next() {
		count++
		if count > q.rows {
			return fmt.Errorf("ClickHouse batch exceeded row budget %d", q.rows)
		}
		var at time.Time
		var metric, tag, instance string
		var value int64
		if err := rows.Scan(&at, &metric, &tag, &instance, &value); err != nil {
			return err
		}
		if _, ok := slices.BinarySearch(q.tags, tag); !ok || metric != a.cfg.ReadMetric && metric != a.cfg.WriteMetric || at.Before(a.start) || !at.Before(a.end) {
			return fmt.Errorf("counter outside bound selection")
		}
		a.add(seriesKey{tag, instance, metric}, at, value)
	}
	return rows.Err()
}

// Bound both expanded SQL and cumulative server-side work across all batches.
func (c Config) queries(start, end time.Time) ([]counterBatch, error) {
	tags := slices.Sorted(maps.Keys(c.TargetAliases))
	var batches []counterBatch
	for len(tags) > 0 {
		n, size := 0, 0
		for n < len(tags) && n < 2048 && size+2*len(tags[n])+4 <= 128<<10 {
			size += 2*len(tags[n]) + 4
			n++
		}
		if n == 0 || len(batches) >= 128 {
			return nil, fmt.Errorf("tag selection exceeds batch limit")
		}
		batches = append(batches, counterBatch{tags: tags[:n]})
		tags = tags[n:]
	}
	count := uint64(len(batches))
	if count == 0 || c.MaxRows < count {
		return nil, fmt.Errorf("insufficient ClickHouse batch budget")
	}
	for i := range batches {
		q := &batches[i]
		q.rows = c.MaxRows / count
		params := strings.Repeat("?,", len(q.tags)-1) + "?"
		q.sql = fmt.Sprintf("SELECT TIMESTAMP, metricName, tag, toJSONString(tuple(host, instance, mount_name, io, uid, pod, thread, statusCode)), val FROM 3fs.counters WHERE metricName IN (?, ?) AND tag IN (%s) AND TIMESTAMP >= ? AND TIMESTAMP < ? ORDER BY tag, instance, metricName, TIMESTAMP LIMIT %d SETTINGS max_execution_time=%d, max_rows_to_read=%d, max_bytes_to_read=%d, max_result_bytes=%d, readonly=1", params, q.rows+1, int(c.Timeout.Seconds()), q.rows, (512<<20)/count, (128<<20)/count)
		q.args = []any{c.ReadMetric, c.WriteMetric}
		for _, tag := range q.tags {
			q.args = append(q.args, tag)
		}
		q.args = append(q.args, start, end)
	}
	return batches, nil
}
