package clickhouse

import (
	"cmp"
	"context"
	"slices"
	"sort"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type seriesKey struct{ tag, instance, metric string }
type span struct {
	first, last      time.Time
	initial, current int64
	invalid          bool
}
type counters struct {
	cfg        Config
	start, end time.Time
	series     map[seriesKey]*span
}

func newCounters(cfg Config, start, end time.Time) *counters {
	return &counters{cfg, start, end, map[seriesKey]*span{}}
}
func (a *counters) add(k seriesKey, at time.Time, value int64) {
	if _, ok := a.cfg.TargetAliases[k.tag]; !ok {
		return
	}
	s := a.series[k]
	if s == nil {
		s = &span{first: at, initial: value}
		a.series[k] = s
	} else if at.Sub(s.last) > a.cfg.MaxGap || !at.After(s.last) || value < s.current {
		s.invalid = true
	}
	if at.Before(a.start) || at.After(a.end) || value < 0 {
		s.invalid = true
	}
	s.current, s.last = value, at
}

type rate struct {
	value         float64
	seen, invalid bool
}
type tagRate struct{ read, write rate }

// Release the per-instance spans after each query. Keep one pair of rates
// per requested tag, including tags for which the server returned no rows.
func (a *counters) rates(tags []string) []tagRate {
	keys := make([]seriesKey, 0, len(a.series))
	for k := range a.series {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		x, y := keys[i], keys[j]
		return cmp.Or(cmp.Compare(x.tag, y.tag), cmp.Compare(x.instance, y.instance), cmp.Compare(x.metric, y.metric)) < 0
	})
	rates := make([]tagRate, len(tags))
	for _, k := range keys {
		s := a.series[k]
		i, _ := slices.BinarySearch(tags, k.tag)
		r, partner := &rates[i].read, &rates[i].write
		other := seriesKey{k.tag, k.instance, a.cfg.WriteMetric}
		if k.metric == a.cfg.WriteMetric {
			r, partner = partner, r
			other.metric = a.cfg.ReadMetric
		}
		if a.series[other] == nil {
			partner.invalid = true
		}
		r.seen = true
		if s.invalid || !s.last.After(s.first) || s.first.Sub(a.start) > a.cfg.MaxGap || a.end.Sub(s.last) > a.cfg.MaxGap {
			r.invalid = true
			continue
		}
		r.value += float64(s.current-s.initial) / s.last.Sub(s.first).Seconds()
	}
	return rates
}

// Query completion order must not change floating point summation or the
// serialized snapshot when several tags refer to the same position.
func (c Config) result(ctx context.Context, start, end time.Time, queries []counterBatch) (model.Fragment, error) {
	f := model.Fragment{Source: "clickhouse", ObservedAt: end, Complete: true}
	type scope struct{ target, chain string }
	indices := make(map[scope]int)
	f.Metrics = make([]model.TargetMetrics, 0, len(c.TargetAliases))
	for _, q := range queries {
		if err := ctx.Err(); err != nil {
			return model.Fragment{}, err
		}
		for i, tag := range q.tags {
			if i%2048 == 0 && ctx.Err() != nil {
				return model.Fragment{}, ctx.Err()
			}
			id, chain := c.scope(tag)
			k := scope{id, chain}
			idx, ok := indices[k]
			if !ok {
				idx = len(f.Metrics)
				indices[k] = idx
				f.Metrics = append(f.Metrics, model.TargetMetrics{
					TargetID: id, ChainID: chain, WindowStart: start, WindowEnd: end,
					Aggregation: "counter_delta_per_second_sum", QueryID: "target-io-v1", SchemaVersion: "3fs-counters-v1",
					Quality: model.DataQuality{Source: f.Source, ObservedAt: end, Complete: true, Confidence: "MetricEstimated"},
				})
			}
			m := &f.Metrics[idx]
			for _, sample := range [...]struct {
				name string
				rate rate
				dst  **float64
			}{
				{c.ReadMetric, q.rates[i].read, &m.ReadBPS},
				{c.WriteMetric, q.rates[i].write, &m.WriteBPS},
			} {
				if !sample.rate.seen || sample.rate.invalid {
					m.Quality.Complete = false
					f.Complete = false
					reason := "missing instance direction, reset, duplicate or insufficient counter coverage"
					if !q.rates[i].read.seen && !q.rates[i].write.seen {
						reason = model.MissingTagReason
					}
					f.Missing = append(f.Missing, model.MissingData{Source: f.Source, Resource: id, Field: sample.name, Reason: reason, ObservedAt: end})
					continue
				}
				if *sample.dst == nil {
					*sample.dst = new(float64)
				}
				**sample.dst += sample.rate.value
			}
			if !m.Quality.Complete {
				m.ReadBPS, m.WriteBPS = nil, nil
			}
		}
	}
	sort.Slice(f.Metrics, func(i, j int) bool {
		x, y := &f.Metrics[i], &f.Metrics[j]
		return cmp.Or(cmp.Compare(x.TargetID, y.TargetID), cmp.Compare(x.ChainID, y.ChainID)) < 0
	})
	state := "Healthy"
	if !f.Complete {
		state = "Degraded"
	}
	f.Paths = []model.PathHealth{{Path: "ObservabilityPath", State: state, ObservedAt: end, Quality: model.DataQuality{Source: f.Source, ObservedAt: end, Complete: f.Complete, Confidence: "ClusterConfirmed"}}}
	if err := ctx.Err(); err != nil {
		return model.Fragment{}, err
	}
	return f, nil
}
