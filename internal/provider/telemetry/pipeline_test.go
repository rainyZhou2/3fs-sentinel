package telemetry

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

type recorded struct{ model.Fragment }

func (r recorded) Name() string { return r.Source }
func (r recorded) Capabilities(context.Context) (model.CapabilitySet, error) {
	return r.Fragment.Capabilities, nil
}
func (r recorded) Collect(ctx context.Context, _ model.CollectInput) (model.Fragment, error) {
	return r.Fragment, ctx.Err()
}

func TestRecoveryEvidenceReplay(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	p := model.DefaultPolicy("lab")
	q := model.DataQuality{ObservedAt: now, MappingVersion: model.StateMappingV1, Complete: true}
	admin := model.Fragment{Source: "admin", ObservedAt: now, Complete: true, Capabilities: model.CapabilitySet{ConfigVersion: "1", ChainVersionCapture: true},
		Targets: []model.Target{{ID: "a", State: model.Serving, Quality: q}, {ID: "b", State: model.Syncing, Quality: q}},
		Chains:  []model.Chain{{ID: "0", Version: "1", OrderedTargetIDs: []string{"a", "b"}, Quality: q}, {ID: "1", Version: "1", OrderedTargetIDs: []string{"a"}, Quality: q}}}
	tel, err := decode(strings.NewReader(progressReport), "lab", now)
	if err != nil {
		t.Fatal(err)
	}
	ch := model.Fragment{Source: "clickhouse", ObservedAt: now, Complete: true}
	zero, safe, read := 0., 100., 30.
	for _, id := range []string{"a", "b"} {
		m := model.TargetMetrics{TargetID: id, WindowStart: now.Add(-p.BaselineWindow), WindowEnd: now, Aggregation: "counter_delta_per_second_sum", SchemaVersion: "3fs-counters-v1", Quality: q, BackgroundRead: &zero, BackgroundWrite: &zero, SafeReadBPS: &safe, SafeWriteBPS: &safe}
		tel.Metrics = append(tel.Metrics, m)
		m.SafeReadBPS, m.SafeWriteBPS, m.BackgroundRead, m.BackgroundWrite = nil, nil, nil, nil
		m.ReadBPS, m.WriteBPS = &read, &zero
		m.ChainID = "0"
		ch.Metrics = append(ch.Metrics, m)
		if id == "a" {
			m.ChainID = "1"
			ch.Metrics = append(ch.Metrics, m)
		}
	}
	s, err := (snapshot.Builder{Providers: []provider.Provider{recorded{admin}, recorded{tel}, recorded{ch}}, Now: func() time.Time { return now }}).Build(t.Context(), "lab")
	if err != nil || !s.Quality.Complete {
		t.Fatalf("capture: %v %+v", err, s)
	}
	path := filepath.Join(t.TempDir(), "capture")
	if _, err := artifact.WriteSnapshot(path, s); err != nil {
		t.Fatal(err)
	}
	replay, _, err := artifact.ReadSnapshot(path, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []*model.ClusterSnapshot{s, replay} {
		g, err := graph.Build(input)
		if err != nil {
			t.Fatal(err)
		}
		a, err := (recovery.Analyzer{}).Analyze(t.Context(), g, p, input.Recoveries)
		if err != nil || len(a) != 1 || !a[0].RecoverySeconds.Known || a[0].RecoverySeconds.Upper != 0.25 || a[0].EffectiveBandwidth.Lower != 40 {
			t.Fatalf("expected 10 remaining bytes over 40 B/s: %v %+v", err, a)
		}
	}
}
