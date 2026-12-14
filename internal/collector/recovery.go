package collector

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
)

type recoveryEndpoint struct {
	Address        string   `json:"address"`
	TLS            tlsFiles `json:"tls"`
	Window         int      `json:"windowSeconds"`
	Alignment      int      `json:"alignmentSeconds"`
	MaxCapacityAge int      `json:"maxCapacityAgeSeconds"`
}

func (e recoveryEndpoint) validate() error {
	if !address(e.Address) || !e.TLS.valid() || !validMeasurementLimits(e.Window, e.Alignment, e.MaxCapacityAge) {
		return errors.New("invalid recovery counter endpoint, window or capacity lifetime")
	}
	return nil
}

func validMeasurementLimits(window, alignment, maxCapacityAge int) bool {
	return window >= 1 && window <= 86400 && alignment >= 1 && alignment <= window && maxCapacityAge >= 1 && maxCapacityAge <= 365*86400
}

func (e recoveryEndpoint) collect(ctx context.Context, client *http.Client, cluster, pin string, age time.Duration) (observations, error) {
	raw, err := getJSON(ctx, client, e.Address, "/v1/recovery-counters", maxMeterFile)
	if err != nil {
		return observations{}, fmt.Errorf("recovery counter fetch: %w", err)
	}
	return e.convert(raw, cluster, pin, time.Now().UTC(), age)
}

type counterReport struct {
	Version  string               `json:"version"`
	Cluster  string               `json:"clusterId"`
	Pin      string               `json:"topologyFingerprint,omitempty"`
	Observed time.Time            `json:"observedAt"`
	Start    time.Time            `json:"windowStart"`
	End      time.Time            `json:"windowEnd"`
	Progress []telemetry.Progress `json:"recoveryProgress"`
	Paths    []pathCounters       `json:"paths"`
	Targets  []targetCounters     `json:"targets"`
}
type pathCounters struct {
	pathCapacity
	Production counterPair `json:"production"`
}
type pathCapacity struct {
	ID       string    `json:"id"`
	Targets  []string  `json:"targetIds"`
	Capacity *float64  `json:"safeCapacityBps"`
	Measured time.Time `json:"measuredAt"`
	Until    time.Time `json:"validUntil"`
}
type targetCounters struct {
	targetCapacity
	Read            *counterPair `json:"read,omitempty"`
	Write           *counterPair `json:"write,omitempty"`
	BackgroundRead  counterPair  `json:"backgroundRead"`
	BackgroundWrite counterPair  `json:"backgroundWrite"`
}
type targetCapacity struct {
	ID        string    `json:"id"`
	SafeRead  *float64  `json:"safeReadBps"`
	SafeWrite *float64  `json:"safeWriteBps"`
	Measured  time.Time `json:"measuredAt"`
	Until     time.Time `json:"validUntil"`
}
type counterPair struct {
	Start *uint64 `json:"startBytes"`
	End   *uint64 `json:"endBytes"`
	First string  `json:"startEpoch"`
	Last  string  `json:"endEpoch"`
}

// Each response holds both window boundaries. Never difference unrelated
// polls or assume an initial value of zero after a restart.
func (p counterPair) rate(seconds int) (*float64, error) {
	if p.Start == nil || p.End == nil || *p.Start > *p.End || !identifier.MatchString(p.First) || p.First != p.Last {
		return nil, errors.New("missing or reset byte counter")
	}
	rate := float64(*p.End-*p.Start) / float64(seconds)
	return &rate, nil
}

func (t targetCounters) metrics(r counterReport, seconds int) (model.TargetMetrics, error) {
	m := model.TargetMetrics{
		TargetID: t.ID, WindowStart: r.Start, WindowEnd: r.End, SchemaVersion: "3fs-counters-v1",
		Aggregation: "counter_delta_per_second_sum", QueryID: "3fsrf-recovery-counters-v1", SafeReadBPS: t.SafeRead, SafeWriteBPS: t.SafeWrite,
	}
	if (t.Read == nil) != (t.Write == nil) {
		return m, errors.New("partial production counters")
	}
	var err error
	if t.Read != nil {
		m.ReadBPS, err = t.Read.rate(seconds)
		if err != nil {
			return m, err
		}
		m.WriteBPS, err = t.Write.rate(seconds)
		if err != nil {
			return m, err
		}
	}
	m.BackgroundRead, err = t.BackgroundRead.rate(seconds)
	if err != nil {
		return m, err
	}
	m.BackgroundWrite, err = t.BackgroundWrite.rate(seconds)
	return m, err
}

func (e recoveryEndpoint) convert(data []byte, cluster, pin string, now time.Time, age time.Duration) (observations, error) {
	var r counterReport
	if err := decode(data, &r); err != nil {
		return observations{}, err
	}
	windowUntil := r.End.Add(time.Duration(e.Alignment) * time.Second)
	if !validMeasurementLimits(e.Window, e.Alignment, e.MaxCapacityAge) || !now.Before(windowUntil) || r.Version != "v1" || r.Cluster != cluster || r.Pin != "" && r.Pin != pin || !fresh(r.Observed, now, age) ||
		!fresh(r.End, now, age) || r.End.After(r.Observed) || r.End.Sub(r.Start) != time.Duration(e.Window)*time.Second ||
		r.End.Nanosecond() != 0 || r.End.Unix()%int64(e.Alignment) != 0 {
		return observations{}, errors.New("invalid counter report identity, freshness or alignment")
	}
	if r.Progress == nil || r.Paths == nil || len(r.Targets) == 0 || len(r.Progress) > 1024 || len(r.Paths) > 1024 || len(r.Targets) > 16384 {
		return observations{}, errors.New("invalid counter inventory size")
	}
	feed := &recoveryFeed{Version: r.Version, Cluster: r.Cluster, Observed: r.Observed, Progress: r.Progress}
	expires := r.End.Add(min(age, time.Duration(e.Alignment)*time.Second))
	check := func(measured, until time.Time, values ...*float64) error {
		if measured.IsZero() || measured.After(r.Observed) || !now.Before(until) {
			return errors.New("invalid or expired capacity measurement")
		}
		maxUntil := measured.Add(time.Duration(e.MaxCapacityAge) * time.Second)
		if !now.Before(maxUntil) {
			return errors.New("capacity exceeds configured maximum age")
		}
		if maxUntil.Before(until) {
			until = maxUntil
		}
		if until.Before(expires) {
			expires = until
		}
		for _, v := range values {
			if v == nil || *v < 0 || math.IsNaN(*v) || math.IsInf(*v, 0) {
				return errors.New("invalid measured capacity")
			}
		}
		return nil
	}
	paths := make(map[string]bool, len(r.Paths))
	for _, path := range r.Paths {
		if !identifier.MatchString(path.ID) || paths[path.ID] {
			return observations{}, errors.New("ambiguous path identity")
		}
		paths[path.ID] = true
		if err := check(path.Measured, path.Until, path.Capacity); err != nil {
			return observations{}, err
		}
		production, err := path.Production.rate(e.Window)
		if err != nil {
			return observations{}, err
		}
		feed.Budgets = append(feed.Budgets, telemetry.PathBudget{ID: path.ID, Targets: path.Targets, Start: r.Start, End: r.End, Production: production, Capacity: path.Capacity})
	}
	targets := make(map[string]bool, len(r.Targets))
	for _, t := range r.Targets {
		if !identifier.MatchString(t.ID) || targets[t.ID] {
			return observations{}, errors.New("ambiguous target identity")
		}
		targets[t.ID] = true
		if err := check(t.Measured, t.Until, t.SafeRead, t.SafeWrite); err != nil {
			return observations{}, err
		}
		m, err := t.metrics(r, e.Window)
		if err != nil {
			return observations{}, err
		}
		feed.Metrics = append(feed.Metrics, m)
	}
	for _, p := range r.Progress {
		if p.Total == nil || p.Completed == nil || *p.Total < *p.Completed || !paths[p.Path] || !targets[p.Source] || !targets[p.Destination] {
			return observations{}, errors.New("missing or inconsistent recovery counters")
		}
	}
	// The joint budget ceases to be usable when the first measurement expires.
	for i := range feed.Metrics {
		feed.Metrics[i].Quality = model.DataQuality{ObservedAt: r.End, StaleAfter: expires, Complete: true}
	}
	digest, err := model.CanonicalHash(r)
	if err != nil {
		return observations{}, err
	}
	feed.rawHash = digest
	return observations{remote: feed, expires: expires, windowEnd: r.End, windowUntil: windowUntil}, nil
}
