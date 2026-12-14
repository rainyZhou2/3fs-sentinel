package httpserver

import "github.com/prometheus/client_golang/prometheus"

type queryMetrics struct {
	requests, build             *prometheus.HistogramVec
	rejected, lookups, verified *prometheus.CounterVec
	entries, bytes              *prometheus.GaugeVec
}

func newQueryMetrics(registry *prometheus.Registry) queryMetrics {
	m := queryMetrics{
		requests: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "srf_console_request_duration_seconds", Help: "Duration of admitted authenticated API calls.", Buckets: prometheus.ExponentialBuckets(.001, 2, 17)}, []string{"route", "role"}),
		build:    prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "srf_console_index_build_duration_seconds", Help: "Cold snapshot decoding and graph build time, excluding waiting.", Buckets: prometheus.ExponentialBuckets(.001, 2, 16)}, []string{"route", "scope"}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "srf_console_rejections_total", Help: "API requests rejected by the worker limit."}, []string{"route", "role"}),
		lookups:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "srf_console_index_total", Help: "Snapshot index lookups by result."}, []string{"route", "scope", "result"}),
		verified: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "srf_console_index_verified_bytes_total", Help: "Section bytes from successful full verification, including cold decodes."}, []string{"route", "scope"}),
		entries:  prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "srf_console_index_entries", Help: "Retained snapshot indexes."}, []string{"scope"}),
		bytes:    prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "srf_console_index_bytes", Help: "Retained snapshots charged at verified section size, not heap bytes."}, []string{"scope"}),
	}
	registry.MustRegister(m.requests, m.build, m.rejected, m.lookups, m.verified, m.entries, m.bytes)
	return m
}

func (m queryMetrics) usage(scope string, p *indexPool) {
	m.entries.WithLabelValues(scope).Set(float64(len(p.entries)))
	m.bytes.WithLabelValues(scope).Set(float64(p.bytes))
}
