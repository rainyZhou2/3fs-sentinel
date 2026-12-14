package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	driver "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
)

type Config struct {
	DSN                     string
	ReadMetric, WriteMetric string
	TargetAliases           map[string]string
	ExpectedInstanceHashes  map[string][]string
	TargetChains, TagChains map[string]string
	Window                  time.Duration
	MaxRows                 uint64
	MaxTotalRows            uint64
	MaxReadRows             uint64
	QueryMode               string
	Timeout                 time.Duration
	MaxConcurrent           int
	MaxGap                  time.Duration
}
type Provider struct {
	Config Config
	Now    func() time.Time
	OpenDB func(string) (*sql.DB, error)
}

func (p Provider) Name() string { return "clickhouse" }
func (p Provider) Capabilities(context.Context) (model.CapabilitySet, error) {
	return model.CapabilitySet{SupportedRPCs: []string{model.TargetIOQuery}}, nil
}
func (p Provider) Collect(ctx context.Context, input model.CollectInput) (fragment model.Fragment, err error) {
	if err := ctx.Err(); err != nil {
		return model.Fragment{}, err
	}
	if err := p.Config.validate(); err != nil {
		return model.Fragment{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, p.Config.Timeout)
	defer cancel()
	open := p.OpenDB
	if open == nil {
		open = func(dsn string) (*sql.DB, error) { return sql.Open("clickhouse", dsn) }
	}
	database, err := open(p.Config.DSN)
	if err != nil {
		return model.Fragment{}, err
	}
	defer func() {
		if closeErr := database.Close(); closeErr != nil {
			fragment = model.Fragment{}
			err = errors.Join(err, closeErr)
		}
	}()
	database.SetMaxOpenConns(max(1, p.Config.MaxConcurrent))
	database.SetMaxIdleConns(max(1, p.Config.MaxConcurrent))
	database.SetConnMaxLifetime(5 * time.Minute)
	if err := database.PingContext(ctx); err != nil {
		return model.Fragment{}, fmt.Errorf("ClickHouse ping: %w", err)
	}
	now := p.Now
	if now == nil {
		now = time.Now
	}
	alignment := int64(p.Config.alignment() / time.Second)
	unix := now().Unix()
	end := time.Unix(unix-unix%alignment, 0).UTC()
	start := end.Add(-p.Config.Window)
	queries, err := p.Config.queries(start, end)
	if err != nil {
		return model.Fragment{}, err
	}
	work, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var workers sync.WaitGroup
	var next atomic.Int64
	for range min(len(queries), max(1, p.Config.MaxConcurrent)) {
		workers.Go(func() {
			for work.Err() == nil {
				i := int(next.Add(1) - 1)
				if i >= len(queries) {
					return
				}
				q := &queries[i]
				a := newCounters(p.Config, start, end)
				if err := a.collectBatch(work, database, *q); err != nil {
					stop(fmt.Errorf("ClickHouse batch %d of %d: %w", i+1, len(queries), err))
					return
				}
				q.rates = a.rates(q.tags)
			}
		})
	}
	workers.Wait()
	if err := context.Cause(work); err != nil {
		return model.Fragment{}, err
	}
	fragment, err = p.Config.result(ctx, start, end, queries)
	if err != nil {
		return model.Fragment{}, err
	}
	if finished := now(); finished.Before(end) || !finished.Before(end.Add(p.Config.alignment())) {
		return model.Fragment{}, fmt.Errorf("ClickHouse collection crossed the aligned window")
	}
	return fragment, nil
}

func (c Config) alignment() time.Duration {
	return min(time.Minute, c.MaxGap).Truncate(time.Second)
}

type counterBatch struct {
	rates                                  []tagRate
	sql                                    string
	args                                   []any
	rows, readRows, readBytes, resultBytes uint64
	tags                                   []string
}

func (a *counters) collectBatch(ctx context.Context, db *sql.DB, q counterBatch) (err error) {
	upstream := a.cfg.QueryMode == QueryUpstream
	seriesLimit := 65536
	if upstream {
		seriesLimit = 1 << 20
		ctx, err = withTagSelection(ctx, q.tags)
		if err != nil {
			return err
		}
	}
	rows, err := db.QueryContext(ctx, q.sql, q.args...)
	if err != nil {
		return fmt.Errorf("fixed ClickHouse query %s: %w", model.TargetIOQuery, err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	var count, decoded, keyBytes uint64
	var at time.Time
	var metric, tag, instance, lastTag string
	var value int64
	for rows.Next() {
		count++
		if count > q.rows {
			return fmt.Errorf("ClickHouse batch exceeded row budget %d", q.rows)
		}
		if err := rows.Scan(&at, &metric, &tag, &instance, &value); err != nil {
			return err
		}
		decoded += uint64(len(metric)+len(tag)+len(instance)) + 16
		if decoded > q.resultBytes || len(instance) > 2048 {
			return fmt.Errorf("ClickHouse decoded result exceeds byte budget")
		}
		if upstream {
			if _, ok := a.cfg.TargetAliases[tag]; !ok {
				return fmt.Errorf("counter outside bound tag selection")
			}
		} else if tag != lastTag {
			if _, ok := slices.BinarySearch(q.tags, tag); !ok {
				return fmt.Errorf("counter outside bound tag selection")
			}
			lastTag = tag
		}
		if tag == "" || metric != a.cfg.ReadMetric && metric != a.cfg.WriteMetric || at.Before(a.start) || at.After(a.end) {
			return fmt.Errorf("counter outside bound selection")
		}
		before := len(a.series)
		a.add(seriesKey{tag, instance, metric}, at, value)
		if len(a.series) > before {
			keyBytes += uint64(len(tag) + len(instance) + len(metric))
		}
		if a.cfg.MaxTotalRows > 0 && (len(a.series) > seriesLimit || keyBytes > 128<<20) {
			return fmt.Errorf("ClickHouse batch exceeds series budget")
		}
	}
	return rows.Err()
}

// A query-scoped external table keeps the entire allow-list bound without
// embedding large literals, creating a persistent table or issuing DDL.
func withTagSelection(ctx context.Context, tags []string) (context.Context, error) {
	table, err := ext.NewTable("rf_tags", ext.Column("selected_tag", "String"))
	if err != nil {
		return nil, err
	}
	for i, tag := range tags {
		if i%2048 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err := table.Append(tag); err != nil {
			return nil, err
		}
	}
	return driver.Context(ctx, driver.WithExternalTable(table)), nil
}

// Bound both expanded SQL and cumulative server-side work across all batches.
func (c Config) batches() ([]counterBatch, error) {
	tags := slices.Sorted(maps.Keys(c.TargetAliases))
	maxBatches := 128
	rows := c.MaxRows
	var readBytes, resultBytes uint64 = 512 << 20, 128 << 20
	if c.MaxTotalRows > 0 {
		maxBatches, rows, readBytes, resultBytes = 512, c.MaxTotalRows, 16<<30, 8<<30
	}
	readRows := c.ReadRowBudget()
	if c.QueryMode == QueryUpstream {
		return []counterBatch{{tags: tags, rows: rows, readRows: readRows, readBytes: readBytes, resultBytes: resultBytes}}, nil
	}
	var batches []counterBatch
	for len(tags) > 0 {
		n, size := 0, 0
		for n < len(tags) && n < 2048 && size+2*len(tags[n])+4 <= 128<<10 {
			size += 2*len(tags[n]) + 4
			n++
		}
		if n == 0 || len(batches) >= maxBatches {
			return nil, fmt.Errorf("tag selection exceeds batch limit")
		}
		batches = append(batches, counterBatch{tags: tags[:n]})
		tags = tags[n:]
	}
	count := uint64(len(batches))
	if count == 0 || rows < count || readRows < count {
		return nil, fmt.Errorf("insufficient ClickHouse batch budget")
	}
	for i := range batches {
		q := &batches[i]
		q.rows = min(maxBatchRows, rows/count)
		q.readRows = min(maxBatchRows, readRows/count)
		q.readBytes = min(512<<20, readBytes/count)
		q.resultBytes = min(128<<20, resultBytes/count)
	}
	return batches, nil
}

func (c Config) queries(start, end time.Time) ([]counterBatch, error) {
	batches, err := c.batches()
	if err != nil {
		return nil, err
	}
	for i := range batches {
		q := &batches[i]
		order := "tag, instance, metricName, TIMESTAMP"
		selection := "SELECT selected_tag FROM rf_tags"
		q.args = []any{c.ReadMetric, c.WriteMetric}
		if c.QueryMode == QueryUpstream {
			// Each series is chronological in the native MergeTree order.
			order = "metricName, host, pod, instance, TIMESTAMP"
		} else {
			selection = strings.Repeat("?,", len(q.tags)-1) + "?"
			for _, tag := range q.tags {
				q.args = append(q.args, tag)
			}
		}
		q.args = append(q.args, start, end)
		q.sql = fmt.Sprintf(`SELECT TIMESTAMP, metricName, tag, toJSONString([host, instance, mount_name, io, uid, pod, thread, statusCode]), val
FROM 3fs.counters WHERE metricName IN (?, ?) AND tag IN (%s) AND TIMESTAMP >= ? AND TIMESTAMP <= ?
ORDER BY %s LIMIT %d SETTINGS max_execution_time=%d, max_rows_to_read=%d, max_result_rows=%d, max_bytes_to_read=%d, max_result_bytes=%d,
read_overflow_mode='throw', result_overflow_mode='throw', sort_overflow_mode='throw', timeout_overflow_mode='throw', readonly=1`,
			selection, order, q.rows+1, int(c.Timeout.Seconds()), q.readRows, q.rows, q.readBytes, q.resultBytes)
		if c.QueryMode == QueryUpstream {
			q.sql += ", optimize_read_in_order=1, max_threads=2, max_block_size=8192, max_memory_usage=536870912, max_rows_in_set=500000, max_bytes_in_set=134217728, set_overflow_mode='throw'"
		}
	}
	return batches, nil
}
