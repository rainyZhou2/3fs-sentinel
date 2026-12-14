package clickhouse

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestRejectUnsafeShards(t *testing.T) {
	for _, part := range []string{`{}`, `{"a":{"targetId":""}}`, `{"a":{"targetId":"1","chainId":""}}`, `{"a":{"targetId":"1","unknown":true}}`, `{"a":{"targetId":"1"},"a":{"targetId":"2"}}`, strings.Repeat(" ", 1<<20) + `{"a":{"targetId":"1"}}`} {
		root := fmt.Sprintf(`{"readMetric":"r","writeMetric":"w","maxTotalRows":24,"tagShards":[{"name":"p","sha256":"%x"}]}`, sha256.Sum256([]byte(part)))
		if _, err := LoadConfigWithShards(t.Context(), []byte(root), "test", func(context.Context, string) ([]byte, error) { return []byte(part), nil }); err == nil {
			t.Error("invalid shard accepted")
		}
	}
	one := `{"a":{"targetId":"1"}}`
	ref := fmt.Sprintf(`{"name":"p","sha256":"%x"}`, sha256.Sum256([]byte(one)))
	for _, bad := range []string{`"maxRows":100,`, `"targetAliases":{"b":"2"},`, `"maxConcurrent":17,`} {
		root := fmt.Sprintf(`{%s"readMetric":"r","writeMetric":"w","maxTotalRows":24000000,"tagShards":[%s]}`, bad, ref)
		if _, err := LoadConfigWithShards(t.Context(), []byte(root), "test", func(context.Context, string) ([]byte, error) { return []byte(one), nil }); err == nil {
			t.Error(bad)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	root := fmt.Sprintf(`{"readMetric":"r","writeMetric":"w","maxTotalRows":24,"tagShards":[%s]}`, ref)
	_, err := LoadConfigWithShards(ctx, []byte(root), "test", func(context.Context, string) ([]byte, error) { t.Fatal("read after cancellation"); return nil, nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestFullQueryBudgets(t *testing.T) {
	cfg := Config{DSN: "test", ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{}, MaxTotalRows: 24000000}
	for i := range 300000 {
		cfg.TargetAliases[fmt.Sprintf("tag-%06d", i)] = "target"
	}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	qs, err := cfg.queries(time.Unix(0, 0), time.Unix(1800, 0))
	if err != nil || len(qs) != 147 {
		t.Fatal(len(qs), err)
	}
	var rows, readBytes, resultBytes uint64
	count := 0
	for _, q := range qs {
		if q.rows < 62*uint64(len(q.tags)) || q.rows > 1000000 || q.readBytes > 512<<20 || q.resultBytes > 128<<20 || strings.Contains(q.sql, "tag-") {
			t.Fatal(q.rows)
		}
		for _, tag := range q.tags {
			if tag != fmt.Sprintf("tag-%06d", count) {
				t.Fatal(tag, count)
			}
			count++
		}
		rows += q.rows
		readBytes += q.readBytes
		resultBytes += q.resultBytes
	}
	if count != len(cfg.TargetAliases) || rows > cfg.MaxTotalRows || readBytes > 16<<30 || resultBytes > 8<<30 {
		t.Fatal(count, rows, readBytes, resultBytes)
	}
	cfg.MaxTotalRows = 64000001
	if cfg.validate() == nil {
		t.Fatal("unbounded row count")
	}
}

func TestRejectPartialQueries(t *testing.T) {
	cfg := Config{MaxTotalRows: 600, Timeout: time.Minute, TargetAliases: map[string]string{"tag": "t"}}
	queries, err := cfg.queries(time.Unix(0, 0), time.Unix(1800, 0))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"read", "result", "sort", "timeout"} {
		if !strings.Contains(queries[0].sql, name+"_overflow_mode='throw'") {
			t.Error("partial result mode permitted", name)
		}
	}
}

func TestUpstreamUsesOneBoundSelectionAndIndependentBudgets(t *testing.T) {
	for _, mode := range []string{"upstream", "batched"} {
		raw := fmt.Sprintf(`{"readMetric":"read_name","writeMetric":"write_name","maxTotalRows":24000000,"maxReadRows":32000000,"targetAliases":{"tag'0":"one","tag'1":"two"},"queryMode":"%s"}`, mode)
		root, parts, err := SplitConfig(t.Context(), []byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfigWithShards(t.Context(), root, "test", func(_ context.Context, name string) ([]byte, error) { return parts[name], nil })
		if err != nil {
			t.Fatal(err)
		}
		for i := range 300000 {
			cfg.TargetAliases[fmt.Sprintf("bound-%06d", i)] = "target"
		}
		qs, err := cfg.queries(time.Unix(0, 0), time.Unix(1800, 0))
		if err != nil {
			t.Fatal(err)
		}
		if mode == "batched" {
			if len(qs) != 147 || !strings.Contains(qs[0].sql, "max_rows_to_read=217687") || qs[0].rows != 163265 {
				t.Fatal("physical and returned budgets not partitioned separately")
			}
			continue
		}
		if len(qs) != 1 || len(qs[0].tags) != len(cfg.TargetAliases) || len(qs[0].args) != 4 {
			t.Fatal("expected one upstream query", len(qs))
		}
		sql := qs[0].sql
		for _, want := range []string{"TIMESTAMP >= ? AND TIMESTAMP <= ?", "tag IN (SELECT", "ORDER BY metricName, host, pod, instance, TIMESTAMP", "max_rows_to_read=32000000", "max_result_rows=24000000", "max_memory_usage=", "max_bytes_to_read=", "max_result_bytes=", "set_overflow_mode='throw'", "readonly=1"} {
			if !strings.Contains(sql, want) {
				t.Errorf("missing %s in %s", want, sql)
			}
		}
		if strings.Contains(sql, "read_name") || strings.Contains(sql, "bound-") || strings.Contains(sql, "tag'") {
			t.Fatal("unbound SQL inputs")
		}
	}
}

func TestInvalidUpstreamConfig(t *testing.T) {
	for _, fields := range []string{`"queryMode":"guess","maxTotalRows":100`, `"queryMode":"upstream","maxTotalRows":100,"maxReadRows":64000001`, `"maxRows":100,"queryMode":"upstream"`, `"maxRows":200,"maxReadRows":64000001`} {
		raw := []byte(fmt.Sprintf(`{"readMetric":"r","writeMetric":"w","targetAliases":{"a":"1"},%s}`, fields))
		if _, _, err := SplitConfig(t.Context(), raw); err == nil {
			t.Error("invalid sharded configuration accepted", fields)
		}
		if _, err := LoadConfig(raw, "test"); err == nil {
			t.Error("invalid inline configuration accepted", fields)
		}
	}
}
