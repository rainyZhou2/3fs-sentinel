package observability

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/prometheus/client_golang/prometheus"
	"sync"
	"time"
)

type Metrics struct {
	Registry                        *prometheus.Registry
	Now                             func() time.Time
	lock                            sync.RWMutex
	observed                        map[string]time.Time
	age                             *prometheus.Desc
	complete, risks, targets, plans *prometheus.GaugeVec
	failures                        *prometheus.CounterVec
	Capture                         *prometheus.HistogramVec
}

func NewMetrics() *Metrics {
	gauge := func(name, help string, labels ...string) *prometheus.GaugeVec {
		return prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "srf_" + name, Help: help}, append([]string{"cluster"}, labels...))
	}
	m := &Metrics{Registry: prometheus.NewRegistry(), Now: time.Now, observed: map[string]time.Time{},
		age:      prometheus.NewDesc("srf_snapshot_age_seconds", "Age of the oldest source at scrape time.", []string{"cluster"}, nil),
		complete: gauge("snapshot_complete", "Latest capture succeeded and was complete."),
		risks:    gauge("chains_at_risk", "Distinct chains per finding reason.", "reason"),
		targets:  gauge("targets", "Observed targets per state.", "state"),
		plans:    gauge("maintenance_plans", "Maintenance plans by phase and cluster reference.", "phase"),
		failures: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "srf_provider_errors_total", Help: "Capture failures by source or stage."}, []string{"cluster", "provider"}),
		Capture:  prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "srf_capture_duration_seconds", Help: "Full snapshot capture latency.", Buckets: prometheus.ExponentialBuckets(.25, 2, 12)}, []string{"cluster"})}
	m.Registry.MustRegister(m, m.complete, m.risks, m.targets, m.plans, m.failures, m.Capture)
	return m
}
func (m *Metrics) Describe(out chan<- *prometheus.Desc) { out <- m.age }
func (m *Metrics) Collect(out chan<- prometheus.Metric) {
	m.lock.RLock()
	defer m.lock.RUnlock()
	for cluster, at := range m.observed {
		out <- prometheus.MustNewConstMetric(m.age, prometheus.GaugeValue, max(0, m.Now().Sub(at).Seconds()), cluster)
	}
}
func (m *Metrics) ObserveFailure(id, reason string) {
	m.complete.WithLabelValues(id).Set(0)
	m.failures.WithLabelValues(id, reason).Inc()
}
func (m *Metrics) Forget(id string) {
	m.lock.Lock()
	defer m.lock.Unlock()
	delete(m.observed, id)
	labels := prometheus.Labels{"cluster": id}
	m.complete.DeletePartialMatch(labels)
	m.risks.DeletePartialMatch(labels)
	m.targets.DeletePartialMatch(labels)
	m.failures.DeletePartialMatch(labels)
	m.Capture.DeletePartialMatch(labels)
}
func (m *Metrics) PlanDelta(cluster, phase string, n float64) {
	if phase == "" {
		phase = "Pending"
	}
	m.plans.WithLabelValues(cluster, phase).Add(n)
}
func (m *Metrics) ObserveSnapshot(s *model.ClusterSnapshot, a *model.AnalysisResult) {
	if s == nil {
		return
	}
	id := s.ClusterID
	m.lock.Lock()
	m.observed[id] = s.ObservedAt
	m.lock.Unlock()
	complete := 0.
	if s.Quality.Complete {
		complete = 1
	}
	m.complete.WithLabelValues(id).Set(complete)
	for _, missing := range s.MissingData {
		if missing.Field == "collect" {
			m.failures.WithLabelValues(id, missing.Source).Inc()
		}
	}
	labels := prometheus.Labels{"cluster": id}
	m.targets.DeletePartialMatch(labels)
	m.risks.DeletePartialMatch(labels)
	counts := map[model.ServingState]int{}
	for _, t := range s.Targets {
		counts[t.State]++
	}
	for state, count := range counts {
		m.targets.WithLabelValues(id, string(state)).Set(float64(count))
	}
	if a == nil {
		return
	}
	risk := map[string]map[string]struct{}{}
	for _, f := range a.Findings {
		if f.ChainID != "" {
			if risk[f.Reason] == nil {
				risk[f.Reason] = map[string]struct{}{}
			}
			risk[f.Reason][f.ChainID] = struct{}{}
		}
	}
	for reason, chains := range risk {
		m.risks.WithLabelValues(id, reason).Set(float64(len(chains)))
	}
}
