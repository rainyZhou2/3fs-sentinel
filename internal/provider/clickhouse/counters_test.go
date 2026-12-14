package clickhouse

import (
	"testing"
	"time"
)

func TestCounterAggregation(t *testing.T) {
	start := time.Unix(0, 0)
	for _, mode := range []string{"good", "reset", "partial", "gap", "empty", "stale", "duplicate"} {
		t.Run(mode, func(t *testing.T) {
			cfg := Config{ReadMetric: "r", WriteMetric: "w", TargetAliases: map[string]string{"tag": "1"}, MaxGap: 10 * time.Second}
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
			f := a.result()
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
