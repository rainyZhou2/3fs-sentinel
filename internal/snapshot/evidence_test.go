package snapshot

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
)

func TestProviderReconciliation(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	q := model.DataQuality{ObservedAt: now, Complete: true, MappingVersion: model.StateMappingV1}
	admin := model.Fragment{Source: "admin", ObservedAt: now, Complete: true, Capabilities: model.CapabilitySet{ConfigVersion: "1"}, Targets: []model.Target{{ID: "a", State: model.Serving, Quality: q}}, Chains: []model.Chain{{ID: "0", Version: "1", OrderedTargetIDs: []string{"a"}}, {ID: "1", Version: "1", OrderedTargetIDs: []string{"a"}}}}
	for _, tc := range []string{"aligned", "partial", "window", "capacity conflict", "invalid membership", "syncing"} {
		t.Run(tc, func(t *testing.T) {
			m := model.TargetMetrics{TargetID: "a", WindowStart: now.Add(-30 * time.Minute), WindowEnd: now, Quality: q, Aggregation: "sum", SchemaVersion: "v1"}
			a, b := m, m
			a.ChainID, b.ChainID = "0", "1"
			ten, safe, zero := 10., 100., 0.
			a.ReadBPS, a.WriteBPS, b.ReadBPS, b.WriteBPS = &ten, &ten, &ten, &ten
			m.SafeReadBPS, m.SafeWriteBPS, m.BackgroundRead, m.BackgroundWrite = &safe, &safe, &zero, &zero
			ch := model.Fragment{Source: "clickhouse", ObservedAt: now, Complete: true, Metrics: []model.TargetMetrics{a, b}}
			h := model.Fragment{Source: "hardware", ObservedAt: now, Complete: true}
			authority := admin
			switch tc {
			case "partial":
				ch.Metrics = ch.Metrics[:1]
			case "invalid membership":
				ch.Metrics[0].ChainID = "2"
			case "window":
				m.WindowEnd = m.WindowEnd.Add(-time.Second)
			case "capacity conflict":
				h.Metrics = []model.TargetMetrics{m}
			case "syncing":
				authority.Targets = []model.Target{{ID: "a", State: model.Syncing, Quality: q}}
			}
			tel := model.Fragment{Source: "telemetry", ObservedAt: now, Complete: true, Metrics: []model.TargetMetrics{m}}
			s, err := (Builder{Providers: []provider.Provider{source{h}, source{tel}, source{authority}, source{ch}}, Now: func() time.Time { return now }}).Build(t.Context(), "lab")
			if err != nil {
				t.Fatal(err)
			}
			if err = s.Validate(); err != nil {
				t.Fatal(err)
			}
			if tc == "aligned" {
				if !s.Quality.Complete || len(s.Metrics) != 3 || s.Metrics[2].ReadBPS == nil || *s.Metrics[2].ReadBPS != 20 || *s.Metrics[2].SafeReadBPS != 100 {
					t.Fatal(s.Metrics, s.MissingData)
				}
			} else if s.Quality.Complete || len(s.MissingData) == 0 {
				t.Fatal("missing evidence not recorded")
			}
		})
	}
}

func TestSingleChainPromotionRoundTrip(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	q := model.DataQuality{ObservedAt: now, Complete: true, MappingVersion: model.StateMappingV1}
	zero, one := 0., 1.
	m := model.TargetMetrics{TargetID: "a", ChainID: "0", WindowStart: now.Add(-30 * time.Minute), WindowEnd: now, Quality: q, Aggregation: "sum", SchemaVersion: "v1", ReadBPS: &zero, WriteBPS: &zero, SafeReadBPS: &one, SafeWriteBPS: &one, BackgroundRead: &zero, BackgroundWrite: &zero}
	admin := model.Fragment{Source: "admin", ObservedAt: now, Complete: true, Capabilities: model.CapabilitySet{ConfigVersion: "1"}, Targets: []model.Target{{ID: "a", State: model.Serving, Quality: q}}, Chains: []model.Chain{{ID: "0", Version: "1", OrderedTargetIDs: []string{"a"}}}, Metrics: []model.TargetMetrics{m}}
	s, err := (Builder{Providers: []provider.Provider{source{admin}}, Now: func() time.Time { return now }}).Build(t.Context(), "lab")
	if err != nil {
		t.Fatal(err)
	}
	g, err := graph.Build(s)
	if err != nil {
		t.Fatal(err)
	}
	if a, ok := g.MetricsForTarget("a"); !ok || a.SafeReadBPS == nil || *a.SafeReadBPS != one {
		t.Fatal("single-chain capacity lost on replay")
	}
}

func TestRecoveryConflictDegradesSnapshot(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	q := model.DataQuality{ObservedAt: now, Complete: true, MappingVersion: model.StateMappingV1}
	admin := model.Fragment{Source: "admin", ObservedAt: now, Complete: true, Capabilities: model.CapabilitySet{ConfigVersion: "1"}, Targets: []model.Target{{ID: "a", State: model.Serving, Quality: q}, {ID: "b", State: model.Syncing, Quality: q}}, Chains: []model.Chain{{ID: "0", Version: "1", OrderedTargetIDs: []string{"a", "b"}}}}
	for _, tc := range []string{"unknown target", "duplicate", "version"} {
		t.Run(tc, func(t *testing.T) {
			task := model.RecoveryTask{ID: "job", SourceTargetID: "a", DestinationTargetID: "b", NetworkPathID: "p"}
			h := model.Fragment{Source: "hardware", ObservedAt: now, Complete: true}
			switch tc {
			case "unknown target":
				task.SourceTargetID = "c"
			case "duplicate":
				h.Recoveries = []model.RecoveryTask{task}
			case "version":
				task.Evidence = &model.RecoveryEvidence{Source: model.ProgressSource, ChainID: "0", ChainVersion: "2", ObservedAt: now}
			}
			tel := model.Fragment{Source: "telemetry", ObservedAt: now, Complete: true, Recoveries: []model.RecoveryTask{task}}
			s, err := (Builder{Providers: []provider.Provider{source{admin}, source{h}, source{tel}}, Now: func() time.Time { return now }}).Build(t.Context(), "lab")
			if err != nil {
				t.Fatal(err)
			}
			if err = s.Validate(); err != nil || s.Quality.Complete || len(s.MissingData) == 0 {
				t.Fatal("unusable observation not isolated", err, s.MissingData)
			}
		})
	}
}
