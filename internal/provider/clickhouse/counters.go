package clickhouse

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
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
	value               float64
	instances           int
	unexpected, invalid bool
	first, last         time.Time
}
type tagRate struct{ read, write rate }

// The intersection describes the span covered by every observed instance.
// It cannot bound the bytes in either missing tail.
func (r rate) failure(start, end time.Time, expected int) string {
	switch {
	case expected == 0:
		return "unverified instance inventory"
	case r.unexpected || r.instances != expected:
		return "missing or unexpected counter instance for direction"
	case r.invalid:
		return "invalid, reset, duplicate or discontinuous counter"
	case !r.first.Equal(start) || !r.last.Equal(end):
		return fmt.Sprintf("inexact boundaries: common span %s, start gap %s, end gap %s, byte error unknown", max(time.Duration(0), r.last.Sub(r.first)), r.first.Sub(start), end.Sub(r.last))
	}
	return ""
}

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
		r := &rates[i].read
		if k.metric == a.cfg.WriteMetric {
			r = &rates[i].write
		}
		if r.instances == 0 || s.first.After(r.first) {
			r.first = s.first
		}
		if r.instances == 0 || s.last.Before(r.last) {
			r.last = s.last
		}
		r.instances++
		hash := sha256.Sum256([]byte(k.instance))
		if _, ok := slices.BinarySearch(a.cfg.ExpectedInstanceHashes[k.tag], hex.EncodeToString(hash[:])); !ok {
			r.unexpected = true
		}
		if s.invalid {
			r.invalid = true
			continue
		}
		// Both samples are required. Adjacent windows may share one endpoint.
		if s.first.Equal(a.start) && s.last.Equal(a.end) && s.last.After(s.first) {
			r.value += float64(s.current-s.initial) / a.end.Sub(a.start).Seconds()
		}
	}
	return rates
}

// A content revision covers the complete mapping, independent of shard
// boundaries. A legitimate resize necessarily has a different revision.
func (c Config) inventoryRevision(ctx context.Context, queries []counterBatch) (string, error) {
	if len(c.ExpectedInstanceHashes) == 0 {
		return "", nil
	}
	h := sha256.New()
	enc := json.NewEncoder(h)
	if err := enc.Encode([3]string{model.TargetIOQuery, c.ReadMetric, c.WriteMetric}); err != nil {
		return "", err
	}
	for _, q := range queries {
		for i, tag := range q.tags {
			if i%2048 == 0 && ctx.Err() != nil {
				return "", ctx.Err()
			}
			target, chain := c.scope(tag)
			if err := enc.Encode(struct {
				Tag, Target, Chain string
				Instances          []string
			}{tag, target, chain, c.ExpectedInstanceHashes[tag]}); err != nil {
				return "", err
			}
		}
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

// Query completion order must not change floating point summation or the
// serialized snapshot when several tags refer to the same position.
func (c Config) result(ctx context.Context, start, end time.Time, queries []counterBatch) (model.Fragment, error) {
	revision, err := c.inventoryRevision(ctx, queries)
	if err != nil {
		return model.Fragment{}, err
	}
	expires := end.Add(c.alignment())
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
					Aggregation: "counter_delta_per_second_sum", QueryID: model.TargetIOQuery, SchemaVersion: "3fs-counters-v1",
					Quality: model.DataQuality{Source: f.Source, ObservedAt: end, Complete: true, Confidence: "MetricEstimated", RawReference: revision, StaleAfter: expires},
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
				if reason := sample.rate.failure(start, end, len(c.ExpectedInstanceHashes[tag])); reason != "" {
					m.Quality.Complete = false
					f.Complete = false
					if revision != "" && q.rates[i].read.instances == 0 && q.rates[i].write.instances == 0 {
						reason = model.MissingTagReason
					}
					if m.Quality.Limitation == "" {
						m.Quality.Limitation = reason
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
	f.Paths = []model.PathHealth{{Path: "ObservabilityPath", State: state, ObservedAt: end, Quality: model.DataQuality{Source: f.Source, ObservedAt: end, Complete: f.Complete, Confidence: "ClusterConfirmed", RawReference: revision, StaleAfter: expires}}}
	if revision == "" {
		f.Paths[0].Quality.Limitation = "unverified instance inventory"
	}
	if err := ctx.Err(); err != nil {
		return model.Fragment{}, err
	}
	return f, nil
}
