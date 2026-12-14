package clickhouse

import (
	"cmp"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"sort"
	"time"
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
func (a *counters) result() model.Fragment {
	f := model.Fragment{Source: "clickhouse", ObservedAt: a.end, Complete: true}
	keys := make([]seriesKey, 0, len(a.series))
	for k := range a.series {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		x, y := keys[i], keys[j]
		return cmp.Or(cmp.Compare(x.tag, y.tag), cmp.Compare(x.instance, y.instance), cmp.Compare(x.metric, y.metric)) < 0
	})
	type pair struct{ tag, metric string }
	sums := map[pair]float64{}
	bad := map[pair]bool{}
	for _, k := range keys {
		s := a.series[k]
		key := pair{k.tag, k.metric}
		if s.invalid || !s.last.After(s.first) || s.first.Sub(a.start) > a.cfg.MaxGap || a.end.Sub(s.last) > a.cfg.MaxGap {
			bad[key] = true
			continue
		}
		sums[key] += float64(s.current-s.initial) / s.last.Sub(s.first).Seconds()
	}
	tags := make([]string, 0, len(a.cfg.TargetAliases))
	for tag := range a.cfg.TargetAliases {
		tags = append(tags, tag)
	}
	sort.Strings(tags)
	type scope struct{ target, chain string }
	metrics := map[scope]*model.TargetMetrics{}
	for _, tag := range tags {
		id := a.cfg.TargetAliases[tag]
		chain := a.cfg.TagChains[tag]
		if chain == "" {
			chain = a.cfg.TargetChains[id]
		}
		k := scope{id, chain}
		m := metrics[k]
		if m == nil {
			m = &model.TargetMetrics{TargetID: id, ChainID: chain, WindowStart: a.start, WindowEnd: a.end, Aggregation: "counter_delta_per_second_sum", QueryID: "target-io-v1", SchemaVersion: "3fs-counters-v1", Quality: model.DataQuality{Source: f.Source, ObservedAt: a.end, Complete: true, Confidence: "MetricEstimated"}}
			metrics[k] = m
		}
		for _, name := range []string{a.cfg.ReadMetric, a.cfg.WriteMetric} {
			key := pair{tag, name}
			v, ok := sums[key]
			if !ok || bad[key] {
				m.Quality.Complete = false
				f.Complete = false
				f.Missing = append(f.Missing, model.MissingData{Source: f.Source, Resource: id, Field: name, Reason: "missing, reset, duplicate or insufficient counter coverage"})
				continue
			}
			dest := &m.ReadBPS
			if name == a.cfg.WriteMetric {
				dest = &m.WriteBPS
			}
			if *dest == nil {
				*dest = new(float64)
			}
			**dest += v
		}
	}
	ids := make([]scope, 0, len(metrics))
	for id := range metrics {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		x, y := ids[i], ids[j]
		return cmp.Or(cmp.Compare(x.target, y.target), cmp.Compare(x.chain, y.chain)) < 0
	})
	for _, id := range ids {
		m := metrics[id]
		if !m.Quality.Complete {
			m.ReadBPS = nil
			m.WriteBPS = nil
		}
		f.Metrics = append(f.Metrics, *m)
	}
	state := "Healthy"
	if !f.Complete {
		state = "Degraded"
	}
	f.Paths = []model.PathHealth{{Path: "ObservabilityPath", State: state, ObservedAt: a.end, Quality: model.DataQuality{Source: f.Source, ObservedAt: a.end, Complete: f.Complete, Confidence: "ClusterConfirmed"}}}
	return f
}
