package clickhouse

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func hashes(instances ...string) []string {
	result := make([]string, len(instances))
	for i, instance := range instances {
		result[i] = fmt.Sprintf("%x", sha256.Sum256([]byte(instance)))
	}
	slices.Sort(result)
	return result
}

func counterResult(t *testing.T, a *counters) model.Fragment {
	t.Helper()
	tags := slices.Sorted(maps.Keys(a.cfg.TargetAliases))
	f, err := a.cfg.result(t.Context(), a.start, a.end, []counterBatch{{tags: tags, rates: a.rates(tags)}})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestCounterAggregation(t *testing.T) {
	start := time.Unix(0, 0)
	for _, mode := range []string{"good", "reset", "partial", "gap", "empty", "stale", "duplicate"} {
		t.Run(mode, func(t *testing.T) {
			cfg := Config{ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{"tag": "1"}, ExpectedInstanceHashes: map[string][]string{"tag": hashes("a", "b")}, MaxGap: 10 * time.Second}
			a := newCounters(cfg, start, start.Add(time.Minute))
			for _, instance := range []string{"a", "b"} {
				for _, m := range []string{"r", "w"} {
					if mode == "empty" || mode == "partial" && m == "w" {
						continue
					}
					for i := 0; i <= 6; i++ {
						if mode == "gap" && i == 2 || mode == "stale" && i >= 5 {
							continue
						}
						value := int64(i * 20)
						if mode == "reset" && i == 3 {
							value = 0
						}
						k := seriesKey{"tag", instance, m}
						a.add(k, start.Add(time.Duration(i)*10*time.Second), value)
						if mode == "duplicate" {
							a.add(k, start.Add(time.Duration(i)*10*time.Second), value)
						}
					}
				}
			}
			f := counterResult(t, a)
			if mode == "good" {
				if !f.Complete || len(f.Metrics) != 1 || *f.Metrics[0].ReadBPS != 4 || *f.Metrics[0].WriteBPS != 4 {
					t.Fatalf("invalid aggregation %+v", f)
				}
			} else if f.Complete || len(f.Missing) == 0 {
				t.Fatal("missing data marked complete")
			}
		})
	}
}

func TestCounterRequiresBothDirectionsForEachInstance(t *testing.T) {
	start := time.Unix(0, 0)
	cfg := Config{ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{"tag": "1"}, ExpectedInstanceHashes: map[string][]string{"tag": hashes("a", "b")}, MaxGap: 10 * time.Second}
	for _, missing := range []string{"r", "w"} {
		a := newCounters(cfg, start, start.Add(20*time.Second))
		for _, instance := range []string{"a", "b"} {
			for _, metric := range []string{"r", "w"} {
				if instance == "b" && metric == missing {
					continue
				}
				key := seriesKey{"tag", instance, metric}
				a.add(key, start, 0)
				a.add(key, start.Add(10*time.Second), 20)
				a.add(key, start.Add(20*time.Second), 40)
			}
		}
		f := counterResult(t, a)
		if f.Complete || len(f.Missing) != 1 || f.Missing[0].Field != missing || f.Missing[0].Reason == model.MissingTagReason ||
			f.Metrics[0].ReadBPS != nil || f.Metrics[0].WriteBPS != nil || f.Metrics[0].Quality.Complete {
			t.Errorf("missing %s hidden by another instance: %+v", missing, f)
		}
	}
}

func TestMissingTagEvidenceRequiresNoSamples(t *testing.T) {
	start := time.Unix(0, 0)
	cfg := Config{ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{"empty": "1", "invalid": "2"}, ExpectedInstanceHashes: map[string][]string{"empty": hashes("x"), "invalid": hashes("x")}, MaxGap: 10 * time.Second}
	a := newCounters(cfg, start, start.Add(time.Minute))
	a.add(seriesKey{"invalid", "x", "r"}, start, -1)
	f := counterResult(t, a)
	if f.Complete || len(f.Missing) != 4 {
		t.Fatal(f)
	}
	for _, m := range f.Missing {
		if !m.ObservedAt.Equal(a.end) || (m.Resource == "1") != (m.Reason == model.MissingTagReason) {
			t.Errorf("incorrect stop-reporting evidence %+v", m)
		}
	}
}

func TestSharedTargetTagScopes(t *testing.T) {
	cfg, err := LoadConfig([]byte(`{"readMetric":"r","writeMetric":"w","targetAliases":{"a":"1","b":"1","all":"1","c":"1"},"tagChains":{"a":"first","b":"second","c":"first"}}`), "test")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(0, 0)
	cfg.ExpectedInstanceHashes = map[string][]string{"a": hashes("x"), "b": hashes("x"), "all": hashes("x"), "c": hashes("x")}
	a := newCounters(cfg, start, start.Add(time.Minute))
	for tag, delta := range map[string]int64{"a": 10, "b": 20, "c": 3, "all": 33} {
		for _, m := range []string{"r", "w"} {
			k := seriesKey{tag, "x", m}
			a.add(k, start, 0)
			a.add(k, start.Add(time.Minute), 60*delta)
		}
	}
	f := counterResult(t, a)
	if !f.Complete || len(f.Metrics) != 3 {
		t.Fatalf("missing scopes %+v", f)
	}
	for i, chain := range []string{"", "first", "second"} {
		m := f.Metrics[i]
		if m.ChainID != chain || *m.ReadBPS != []float64{33, 13, 20}[i] || *m.WriteBPS != *m.ReadBPS {
			t.Fatal(m)
		}
	}
}
func TestRejectUnboundTagChains(t *testing.T) {
	for _, mapping := range []string{`"tagChains":{"z":"first"}`, `"tagChains":{"a":"first"},"targetChains":{"1":"second"}`, `"targetChains":{"3":"second"}`, `"tagChains":{"a":""}`} {
		if _, err := LoadConfig([]byte(`{"readMetric":"r","writeMetric":"w","targetAliases":{"a":"1"},`+mapping+`}`), "test"); err == nil {
			t.Error(mapping)
		}
	}
}

func TestQueryBudgetAndBinding(t *testing.T) {
	cfg, err := LoadConfig([]byte(`{"readMetric":"read_name","writeMetric":"write_name","targetAliases":{"bound_tag":"a"},"maxRows":32,"timeout":3000000000}`), "test")
	if err != nil {
		t.Fatal(err)
	}
	batches, err := cfg.queries(time.Unix(0, 0), time.Unix(60, 0))
	if err != nil || len(batches) != 1 {
		t.Fatal(err)
	}
	q, args := batches[0].sql, batches[0].args
	for _, want := range []string{"TIMESTAMP >= ? AND TIMESTAMP <= ?", "tag IN (?)", "LIMIT 33", "max_execution_time=3", "max_rows_to_read=32", "max_bytes_to_read=", "max_result_bytes=", "readonly=1"} {
		if !strings.Contains(q, want) {
			t.Error(want)
		}
	}
	if strings.Contains(q, "bound_tag") || strings.Contains(q, "read_name") || len(args) != 5 || args[2] != "bound_tag" {
		t.Fatal("inputs not bound")
	}
}

func TestQuerySlicesShareBudget(t *testing.T) {
	c := Config{TargetAliases: map[string]string{}, MaxRows: 1000000, Timeout: time.Second, ReadMetric: "reads", WriteMetric: "writes"}
	for i := 0; i < 3000; i++ {
		c.TargetAliases[fmt.Sprintf("tag'%05d", i)] = "a"
	}
	batches, err := c.queries(time.Unix(0, 0), time.Unix(60, 0))
	if err != nil || len(batches) < 2 {
		t.Fatal(len(batches), err)
	}
	count := 0
	var rows uint64
	for _, q := range batches {
		rows += q.rows
		if strings.Contains(q.sql, "tag'") || len(q.args) != strings.Count(q.sql, "?") {
			t.Fatal("not scalar bound")
		}
		for _, id := range q.args[2 : len(q.args)-2] {
			if id != fmt.Sprintf("tag'%05d", count) {
				t.Fatal(count, id)
			}
			count++
		}
	}
	if count != 3000 || rows > c.MaxRows {
		t.Fatal(count, rows)
	}
	c.MaxRows = 1
	if _, err := c.queries(time.Unix(0, 0), time.Unix(60, 0)); err == nil {
		t.Fatal("fractional query budget")
	}
}
