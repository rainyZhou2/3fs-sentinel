package clickhouse

import (
	"context"
	"database/sql"
	"fmt"

	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	_ "github.com/ClickHouse/clickhouse-go/v2"
)

type Config struct {
	DSN                     string
	ReadMetric, WriteMetric string
	TargetAliases           map[string]string
	TargetChains            map[string]string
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
	query := fmt.Sprintf("SELECT TIMESTAMP, metricName, tag, toJSONString(tuple(host, instance, mount_name, io, uid, pod, thread, statusCode)), val FROM 3fs.counters WHERE metricName IN (?, ?) AND TIMESTAMP >= ? AND TIMESTAMP < ? ORDER BY tag, instance, metricName, TIMESTAMP LIMIT %d SETTINGS max_execution_time=%d, max_rows_to_read=%d, max_bytes_to_read=536870912, max_result_bytes=134217728, readonly=1", p.Config.MaxRows+1, int(p.Config.Timeout.Seconds()), p.Config.MaxRows)
	rows, err := database.QueryContext(ctx, query, p.Config.ReadMetric, p.Config.WriteMetric, start, end)
	if err != nil {
		return model.Fragment{}, fmt.Errorf("fixed ClickHouse query target-io-v1: %w", err)
	}
	defer rows.Close()
	a := newCounters(p.Config, start, end)
	var count uint64
	for rows.Next() {
		count++
		if count > p.Config.MaxRows {
			return model.Fragment{}, fmt.Errorf("ClickHouse query exceeded row budget %d", p.Config.MaxRows)
		}
		var at time.Time
		var metric, tag, instance string
		var value int64
		if err := rows.Scan(&at, &metric, &tag, &instance, &value); err != nil {
			return model.Fragment{}, err
		}
		a.add(seriesKey{tag, instance, metric}, at, value)
	}
	if err := rows.Err(); err != nil {
		return model.Fragment{}, err
	}
	return a.result(), nil
}
