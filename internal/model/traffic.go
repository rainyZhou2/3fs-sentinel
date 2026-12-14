package model

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// Preserve the oldest observation and earliest expiry of all contributing rows.
func (q *DataQuality) Include(other DataQuality, at time.Time) {
	q.Complete = q.Complete && other.Complete && !q.ObservedAt.After(at) && !other.ObservedAt.After(at)
	if other.ObservedAt.Before(q.ObservedAt) {
		q.ObservedAt = other.ObservedAt
	}
	if q.StaleAfter.IsZero() || !other.StaleAfter.IsZero() && other.StaleAfter.Before(q.StaleAfter) {
		q.StaleAfter = other.StaleAfter
	}
}

// ReconcileTraffic works on a private slice for one target. A partial set of
// positions can be checked against an independent total, never extrapolated.
func ReconcileTraffic(rows []TargetMetrics, members int, at time.Time) ([]TargetMetrics, string) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].ChainID != rows[j].ChainID {
			return rows[i].ChainID < rows[j].ChainID
		}
		return rows[i].WindowEnd.After(rows[j].WindowEnd)
	})
	latest := rows[:0]
	for _, m := range rows {
		var revision string
		for _, m := range latest {
			if !m.comparableCounters() {
				return nil, "unverified ClickHouse instance inventory or counter boundaries"
			}
			if m.Quality.Source == "clickhouse" {
				if revision != "" && revision != m.Quality.RawReference {
					return nil, "conflicting ClickHouse instance inventories"
				}
				revision = m.Quality.RawReference
			}
		}
		if len(latest) == 0 || latest[len(latest)-1].ChainID != m.ChainID {
			latest = append(latest, m)
		}
	}
	if len(latest) == 0 || len(latest) == 1 && latest[0].ChainID == "" {
		return latest, ""
	}
	total := latest[0]
	positions := latest
	if total.ChainID == "" {
		positions = latest[1:]
	} else {
		total.ChainID = ""
		total.ReadBPS, total.WriteBPS = nil, nil
		total.SafeReadBPS, total.SafeWriteBPS, total.BackgroundRead, total.BackgroundWrite = nil, nil, nil, nil
	}
	var read, write float64
	for _, m := range positions {
		if !total.Aligned(m) || !m.Quality.Complete || m.ReadBPS == nil || m.WriteBPS == nil {
			return nil, "incomplete or misaligned chain measurements"
		}
		if m.SafeReadBPS != nil || m.SafeWriteBPS != nil || m.BackgroundRead != nil || m.BackgroundWrite != nil {
			if members != 1 || len(positions) != len(latest) {
				return nil, "capacity and background must be target scoped"
			}
			total.SafeReadBPS, total.SafeWriteBPS, total.BackgroundRead, total.BackgroundWrite = m.SafeReadBPS, m.SafeWriteBPS, m.BackgroundRead, m.BackgroundWrite
		}
		total.Quality.Include(m.Quality, at)
		read += *m.ReadBPS
		write += *m.WriteBPS
	}
	if !total.Quality.Complete || math.IsInf(read, 0) || math.IsInf(write, 0) {
		return nil, "invalid aggregate measurements"
	}
	complete := len(positions) == members
	if total.ReadBPS == nil && total.WriteBPS == nil && complete {
		total.ReadBPS, total.WriteBPS = &read, &write
		total.QueryID = "sum-chain-io-v1"
	} else {
		agrees := func(measured *float64, sum float64) bool {
			if measured == nil {
				return false
			}
			// Compare only within roundoff from independent counter summation.
			slack := math.Max(*measured, sum) * 1e-12
			return sum-*measured <= slack && (!complete || *measured-sum <= slack)
		}
		if !agrees(total.ReadBPS, read) || !agrees(total.WriteBPS, write) {
			return nil, "chain totals disagree or coverage insufficient"
		}
	}
	for i := range positions {
		positions[i].Quality.Include(total.Quality, at)
	}
	if len(positions) == len(latest) {
		return append([]TargetMetrics{total}, positions...), ""
	}
	latest[0] = total
	return latest, ""
}

func (m *TargetMetrics) BindObservation(source string, observed time.Time) error {
	if err := m.Validate(); err != nil {
		return err
	}
	if m.WindowEnd.After(observed) || m.Aggregation == "" || m.SchemaVersion == "" || m.ReadBPS == nil && m.WriteBPS == nil && m.BackgroundRead == nil && m.BackgroundWrite == nil && m.SafeReadBPS == nil && m.SafeWriteBPS == nil {
		return fmt.Errorf("invalid target observation window")
	}
	q := DataQuality{Source: source, Confidence: "MetricEstimated", ObservedAt: m.WindowEnd, Complete: true}
	if m.Quality != (DataQuality{}) {
		q.Include(m.Quality, observed)
	}
	m.Quality = q
	return nil
}

// BindMetricObservations prevents a fresh provider envelope from extending
// the validity of the measurements it contains.
func (f *Fragment) BindMetricObservations(observed time.Time) error {
	for i := range f.Metrics {
		m := &f.Metrics[i]
		if err := m.BindObservation(f.Source, observed); err != nil {
			return err
		}
		q := &m.Quality
		if !q.Complete || q.ObservedAt.IsZero() || !q.StaleAfter.IsZero() && !observed.Before(q.StaleAfter) {
			q.Complete = false
			f.Complete = false
			f.Missing = append(f.Missing, MissingData{Source: f.Source, Resource: m.TargetID, Field: "metricQuality", Reason: "missing, incomplete or expired metric observation"})
		}
		if !q.ObservedAt.IsZero() && q.ObservedAt.Before(f.ObservedAt) {
			f.ObservedAt = q.ObservedAt
		}
	}
	return nil
}
