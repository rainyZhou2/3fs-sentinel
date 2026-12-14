package calibration

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/redirection"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
)

type ModelError struct {
	Model     string   `json:"model"`
	Predicted int      `json:"predicted"`
	Compared  int      `json:"compared"`
	MAE       *float64 `json:"meanAbsoluteErrorBps"`
}
type Comparison struct {
	PredictedTargets int          `json:"predictedTargets"`
	ObservedTargets  int          `json:"observedTargets"`
	MatchedTargets   int          `json:"matchedTargets"`
	PredictedChains  int          `json:"predictedChains"`
	ObservedChains   int          `json:"observedChains"`
	MatchedChains    int          `json:"matchedChains"`
	VersionChanges   int          `json:"chainVersionChanges"`
	Models           []ModelError `json:"models"`
	Limitations      []string     `json:"limitations,omitempty"`
}

func Compare(ctx context.Context, base, post *graph.Graph, p model.Policy, kind, id string, event time.Time) (Comparison, error) {
	var r Comparison
	a, b := base.Snapshot(), post.Snapshot()
	if a.ClusterID != b.ClusterID || !event.After(a.CreatedAt) || !event.Before(b.ObservedAt) {
		return r, fmt.Errorf("expected same-cluster captures strictly bracketing event")
	}
	projection, err := (redirection.Analyzer{}).Analyze(ctx, base, p, kind, id)
	if err != nil {
		return r, err
	}
	if !event.Before(planner.ValidUntil(a, p)) {
		r.Limitations = append(r.Limitations, "baseline expired before or at event")
	}
	blast := projection.Blast
	r.PredictedTargets = len(blast.FailedTargetIDs)
	r.PredictedChains = len(blast.AffectedChainIDs)
	changed := a.ConfigVersion != b.ConfigVersion || a.Capabilities.Release != b.Capabilities.Release || len(a.Targets) != len(b.Targets) || len(a.Chains) != len(b.Chains)
	lost := map[string]bool{}
	for _, t := range a.Targets {
		if err := ctx.Err(); err != nil {
			return r, err
		}
		v, ok := post.Target(t.ID)
		if !ok || !slices.Equal(base.DomainsForTarget(t.ID), post.DomainsForTarget(t.ID)) || t.NodeID != v.NodeID || t.PhysicalDevice != v.PhysicalDevice || !t.Quality.Complete || !v.Quality.Complete || v.State == model.Unknown || t.State == model.Unknown || model.NormalizeState(t.RawPublicState) != t.State || model.NormalizeState(v.RawPublicState) != v.State {
			changed = true
			continue
		}
		if t.State == model.Serving && v.State != model.Serving {
			lost[t.ID] = true
		}
	}
	r.ObservedTargets = len(lost)
	for _, target := range blast.FailedTargetIDs {
		if lost[target] {
			r.MatchedTargets++
		}
	}
	observedChains := map[string]bool{}
	for _, c := range a.Chains {
		other, ok := post.Chain(c.ID)
		if !ok || !c.Quality.Complete || !other.Quality.Complete || !slices.Equal(c.OrderedTargetIDs, other.OrderedTargetIDs) || !slices.Equal(c.PreferredTargetIDs, other.PreferredTargetIDs) {
			changed = true
		}
		if ok && other.Version != c.Version {
			r.VersionChanges++
		}
		for _, target := range c.OrderedTargetIDs {
			if lost[target] {
				observedChains[c.ID] = true
				break
			}
		}
	}
	r.ObservedChains = len(observedChains)
	for _, chain := range blast.AffectedChainIDs {
		if observedChains[chain] {
			r.MatchedChains++
		}
	}
	if changed {
		r.Limitations = append(r.Limitations, "topology changed or unconfirmed")
	}
	if r.PredictedChains == 0 || r.MatchedTargets != r.PredictedTargets || r.MatchedTargets != r.ObservedTargets || r.MatchedChains != r.PredictedChains || r.MatchedChains != r.ObservedChains {
		r.Limitations = append(r.Limitations, "failure set mismatch or no mapped chains")
	}
	for _, s := range []*model.ClusterSnapshot{a, b} {
		if !s.Quality.Complete || s.ConfigChangedDuringCapture || len(s.MissingData) > 0 || s.Stale(s.CreatedAt) || !s.Capabilities.ChainVersionCapture || s.ConfigVersion == "unknown" || s.Capabilities.ConfigVersion != s.ConfigVersion {
			r.Limitations = append(r.Limitations, "incomplete or inconsistent capture")
			break
		}
	}
	if len(a.Recoveries)+len(b.Recoveries) > 0 {
		r.Limitations = append(r.Limitations, "peak recovery traffic cannot be compared to window means")
	}
	comparable := len(r.Limitations) == 0
	for _, scenario := range projection.Models {
		score := ModelError{Model: scenario.Model, Predicted: len(scenario.Loads)}
		mean := 0.
		var window model.TargetMetrics
		for _, load := range scenario.Loads {
			if !comparable {
				break
			}
			if err := ctx.Err(); err != nil {
				return r, err
			}
			before, _ := base.MetricsForTarget(load.TargetID)
			after, found := post.MetricsForTarget(load.TargetID)
			observed := recovery.Production(post, p, load.TargetID)
			if !found || !observed.Known || !load.ProjectedReadBPS.Known || after.WindowStart.Before(event) || before.SchemaVersion != after.SchemaVersion || before.Aggregation != after.Aggregation {
				continue
			}
			if window.WindowEnd.IsZero() {
				window = after
			}
			if !after.Aligned(window) {
				continue
			}
			score.Compared++
			mean += (math.Abs(load.ProjectedReadBPS.Upper-observed.Read) - mean) / float64(score.Compared)
		}
		if score.Compared > 0 {
			score.MAE = &mean
		}
		if score.Compared == 0 || score.Compared != score.Predicted {
			r.Limitations = append(r.Limitations, scenario.Model+": incomplete comparable read windows")
		}
		r.Models = append(r.Models, score)
	}
	return r, nil
}
