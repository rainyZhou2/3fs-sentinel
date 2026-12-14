package main

import (
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/prometheus/client_golang/prometheus"
)

type retentionMetrics struct {
	total, available, readOnly, volumeOK, volumeAt  prometheus.Gauge
	protected, protectedObjects, expired, oldestAge prometheus.Gauge
	success, successAt, duration                    prometheus.Gauge
	removed                                         prometheus.Counter
	failures                                        *prometheus.CounterVec
}

func newRetentionMetrics(registry *prometheus.Registry, enabled bool) *retentionMetrics {
	gauge := func(name, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "srf_artifact_" + name, Help: help})
		registry.MustRegister(g)
		return g
	}
	active := gauge("retention_enabled", "Whether age-based pruning is enabled on this replica.")
	if enabled {
		active.Set(1)
	}
	m := &retentionMetrics{
		total:            gauge("volume_bytes", "Filesystem size at the last successful sample."),
		available:        gauge("available_bytes", "Free bytes available to an unprivileged writer at last sample."),
		readOnly:         gauge("read_only", "Whether the last sampled filesystem was mounted read-only."),
		volumeOK:         gauge("volume_success", "Whether the last capacity sample succeeded."),
		volumeAt:         gauge("volume_timestamp_seconds", "Timestamp of last successful capacity sample."),
		protected:        gauge("protected_bytes", "Logical manifest and section bytes behind distinct protected references."),
		protectedObjects: gauge("protected_objects", "Number of distinct protected objects."),
		expired:          gauge("expired_objects", "Unprotected entries older than retention at last complete scan."),
		oldestAge:        gauge("oldest_unprotected_age_seconds", "Age of oldest unprotected object or staging directory at last scan, zero if absent."),
		success:          gauge("retention_success", "Whether the last retention pass succeeded."),
		successAt:        gauge("retention_timestamp_seconds", "Timestamp of last successful retention pass."),
		duration:         gauge("retention_duration_seconds", "Duration of last attempted retention pass."),
		removed:          prometheus.NewCounter(prometheus.CounterOpts{Name: "srf_artifact_removed_total", Help: "Entries removed by age-based retention."}),
		failures:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: "srf_artifact_retention_failures_total", Help: "Interrupted retention passes by processing stage."}, []string{"stage"}),
	}
	registry.MustRegister(m.removed, m.failures)
	return m
}

func (m *retentionMetrics) record(inventory artifact.Inventory, now time.Time) {
	m.protected.Set(float64(inventory.ProtectedBytes))
	m.protectedObjects.Set(float64(inventory.ProtectedObjects))
	m.expired.Set(float64(inventory.ExpiredObjects))
	age := 0.
	if !inventory.OldestUnprotected.IsZero() {
		age = max(0, now.Sub(inventory.OldestUnprotected).Seconds())
	}
	m.oldestAge.Set(age)
	m.success.Set(1)
	m.successAt.SetToCurrentTime()
}
