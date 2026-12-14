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
		if q.rows < 60*uint64(len(q.tags)) || q.rows > 1000000 || q.readBytes > 512<<20 || q.resultBytes > 128<<20 || strings.Contains(q.sql, "tag-") {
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
