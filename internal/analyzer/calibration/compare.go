package calibration

import (
	"context"
	"fmt"
	"math"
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
	projection, err := (redirection.Analyzer{}).Analyze(ctx, base, p, kind, id)
	if err != nil {
		return Comparison{}, err
	}
	return CompareProjection(ctx, base, post, p, projection, event)
}

// CompareProjection scores the saved forecast without fitting it to the outcome.
func CompareProjection(ctx context.Context, base, post *graph.Graph, p model.Policy, projection model.RedirectionResult, event time.Time) (Comparison, error) {
	return compareProjection(ctx, base, post, p, projection, event, false)
}

// CompareLegacyProjection preserves v1 diagnostic replay of complete captures
// that predate management provenance. A partial capture never gets this waiver.
func CompareLegacyProjection(ctx context.Context, base, post *graph.Graph, p model.Policy, projection model.RedirectionResult, event time.Time) (Comparison, error) {
	return compareProjection(ctx, base, post, p, projection, event, true)
}

func compareProjection(ctx context.Context, base, post *graph.Graph, p model.Policy, projection model.RedirectionResult, event time.Time, legacy bool) (Comparison, error) {
	var r Comparison
	a, b := base.Snapshot(), post.Snapshot()
	if a.ClusterID != b.ClusterID || !event.After(a.CreatedAt) || !event.Before(b.ObservedAt) {
		return r, fmt.Errorf("expected same-cluster captures strictly bracketing event")
	}
	if !event.Before(planner.ValidUntil(a, p)) {
		r.Limitations = append(r.Limitations, "baseline expired before or at event")
	}
	partial := !b.Quality.Complete || len(b.MissingData) > 0
	requireAuthority := !legacy || partial
	if requireAuthority {
		for _, stage := range []struct {
			capture *graph.Graph
			after   time.Time
			name    string
		}{{base, time.Time{}, "baseline"}, {post, event, "post-event"}} {
			if err := faultAuthority(ctx, stage.capture, p, stage.after); err != nil {
				if ctx.Err() != nil {
					return r, ctx.Err()
				}
				r.Limitations = append(r.Limitations, stage.name+": "+err.Error())
			}
		}
	}
	blast := projection.Blast
	r.PredictedTargets = len(blast.FailedTargetIDs)
	r.PredictedChains = len(blast.AffectedChainIDs)
	changed := false
	lost := map[string]bool{}
	for _, t := range a.Targets {
		if err := ctx.Err(); err != nil {
			return r, err
		}
		v, ok := post.Target(t.ID)
		if !ok || !t.Quality.UsableAt(a.CreatedAt, p.Guardrails.SnapshotMaxAge) || !v.Quality.UsableAt(b.CreatedAt, p.Guardrails.SnapshotMaxAge) ||
			t.State != model.Serving || v.State != model.Serving && v.State != model.Offline || model.NormalizeState(t.RawPublicState) != t.State || model.NormalizeState(v.RawPublicState) != v.State {
			changed = true
			continue
		}
		if v.State == model.Offline {
			lost[t.ID] = true
		}
	}
	r.ObservedTargets = len(lost)
	r.MatchedTargets = matches(blast.FailedTargetIDs, lost)
	observedChains := map[string]bool{}
	for _, c := range a.Chains {
		other, ok := post.Chain(c.ID)
		if !ok || !c.Quality.UsableAt(a.CreatedAt, p.Guardrails.SnapshotMaxAge) || !other.Quality.UsableAt(b.CreatedAt, p.Guardrails.SnapshotMaxAge) {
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
	r.MatchedChains = matches(blast.AffectedChainIDs, observedChains)
	var stopped map[string]bool
	if partial && !changed && len(r.Limitations) == 0 {
		var reason string
		stopped, reason = faultGaps(post, p, event, lost)
		if reason != "" {
			r.Limitations = append(r.Limitations, "incomplete post-event evidence: "+reason)
		}
	}
	if changed || !base.SameFaultPlacement(post, stopped) {
		r.Limitations = append(r.Limitations, "topology changed or unconfirmed")
	}
	if r.PredictedChains == 0 || r.MatchedTargets != r.PredictedTargets || r.MatchedTargets != r.ObservedTargets || r.MatchedChains != r.PredictedChains || r.MatchedChains != r.ObservedChains {
		r.Limitations = append(r.Limitations, "failure set mismatch or no mapped chains")
	}
	if !a.Quality.Complete || len(a.MissingData) > 0 {
		r.Limitations = append(r.Limitations, "incomplete baseline")
	}
	for _, g := range []*graph.Graph{base, post} {
		s := g.Snapshot()
		if s.ConfigChangedDuringCapture || s.ObservedAt.After(s.CreatedAt) || !s.CreatedAt.Before(planner.ValidUntil(s, p)) || !s.Capabilities.ChainVersionCapture || s.ConfigVersion == "unknown" || s.Capabilities.ConfigVersion != s.ConfigVersion {
			r.Limitations = append(r.Limitations, "incomplete or inconsistent capture")
			break
		}
		var since time.Time
		if g == post {
			since = event
		}
		if err := checkCoverage(ctx, g, p, since, requireAuthority); err != nil {
			if ctx.Err() != nil {
				return r, ctx.Err()
			}
			r.Limitations = append(r.Limitations, err.Error())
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
		if score.Compared > 0 && score.Compared == score.Predicted {
			score.MAE = &mean
		} else {
			score.Compared = 0
			r.Limitations = append(r.Limitations, scenario.Model+": incomplete comparable read windows")
		}
		r.Models = append(r.Models, score)
	}
	return r, nil
}

func matches(predicted []string, observed map[string]bool) int {
	matched := make(map[string]bool, len(observed))
	for _, id := range predicted {
		if observed[id] {
			matched[id] = true
		}
	}
	return len(matched)
}
