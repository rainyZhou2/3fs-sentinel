package calibration

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

// Only the admin captures establish which targets went offline. A telemetry
// timeout or an empty counter series on its own cannot establish a failure.
func faultGaps(base, post *graph.Graph, p model.Policy, event time.Time, lost map[string]bool) (map[string]bool, string) {
	s := post.Snapshot()
	if s.Quality.Complete || len(s.MissingData) == 0 {
		return nil, "unexplained snapshot quality"
	}
	for _, g := range []*graph.Graph{base, post} {
		capture := g.Snapshot()
		management := false
		for _, path := range capture.Paths {
			if path.Path == "ManagementPath" && path.State == "Healthy" && path.Quality.Source == "admin" &&
				path.ObservedAt.Equal(path.Quality.ObservedAt) && path.Quality.UsableAt(capture.CreatedAt, p.Guardrails.SnapshotMaxAge) &&
				(g == base || path.ObservedAt.After(event)) {
				management = true
			}
		}
		if !management || !model.ValidTopologyFingerprint(capture.Capabilities.TopologyFingerprint) || len(capture.ChainTables) == 0 {
			return nil, "unconfirmed management evidence"
		}
		for _, t := range capture.Targets {
			if t.Quality.Source != "admin_cli/list-targets" || t.DiskIndex == nil || *t.DiskIndex < 0 || g == post && !t.Quality.ObservedAt.After(event) {
				return nil, "unconfirmed target state or disk slot"
			}
		}
	}

	stopped := map[string]bool{}
	noCounters := map[string]bool{}
	var reference model.TargetMetrics
	for _, t := range s.Targets {
		if t.State == model.Serving {
			reference, _ = post.MetricsForTarget(t.ID)
			break
		}
	}
	for _, gap := range s.MissingData {
		id := gap.Resource
		switch gap.Source {
		case "telemetry":
			if gap.Field != "nodeReport" || gap.Reason != model.NodeUnreachable && gap.Reason != model.NodeTimeout ||
				stopped[id] || !gap.ObservedAt.After(event) || gap.ObservedAt.After(s.CreatedAt) || gap.ObservedAt.Before(s.ObservedAt) {
				return nil, "unconfirmed node report gap"
			}
			n, ok := post.Node(id)
			targets, err := post.TargetsForResource("node", id)
			if !ok || !strings.EqualFold(n.Role, "storage") || err != nil || !n.Quality.UsableAt(s.CreatedAt, p.Guardrails.SnapshotMaxAge) {
				return nil, "unconfirmed storage node"
			}
			for _, target := range targets {
				if !lost[target] {
					return nil, "node report missing outside the confirmed failure"
				}
			}
			stopped[id] = true
		case "clickhouse":
			// Earlier captures omitted the time and combined counter failure
			// reasons. Require the actual unusable position row in either format.
			legacy := gap.ObservedAt.IsZero() && gap.Reason == "missing, reset, duplicate or insufficient counter coverage"
			if !lost[id] || gap.Field == "" || !legacy && (gap.Reason != model.MissingTagReason || !gap.ObservedAt.Equal(reference.WindowEnd)) {
				return nil, "counter gap outside the confirmed failure or window"
			}
			noCounters[id] = true
		case "snapshot-builder":
			if gap.Field != "chainTraffic" || !lost[id] || gap.Reason != "incomplete or misaligned chain measurements" || post.MetricIssue(id) != gap.Reason {
				return nil, "unexplained reconciliation failure"
			}
		default:
			return nil, "missing unrelated source"
		}
	}
	seen := map[string]bool{}
	for _, m := range s.Metrics {
		if !lost[m.TargetID] {
			continue
		}
		if !reference.Aligned(m) {
			return nil, "misaligned failed-target window"
		}
		if !m.Quality.Complete {
			if !noCounters[m.TargetID] || m.ChainID == "" || m.Quality.Source != "clickhouse" || m.QueryID != "target-io-v1" ||
				!m.Quality.ObservedAt.Equal(m.WindowEnd) || m.ReadBPS != nil || m.WriteBPS != nil {
				return nil, "unconfirmed failed-target counter gap"
			}
			seen[m.TargetID] = true
		}
	}
	if len(seen) != len(noCounters) || len(stopped)+len(seen) == 0 {
		return nil, "missing evidence does not match counter rows"
	}
	return stopped, ""
}

func checkCoverage(ctx context.Context, g *graph.Graph, p model.Policy, since time.Time, measured bool) error {
	positions, usable, err := g.PositionCoverage(ctx, p)
	if err != nil {
		return err
	}
	if positions == 0 || usable != positions {
		return errors.New("incomplete serving position coverage")
	}
	if measured {
		count, err := g.ClickHousePositions(ctx, p)
		if err != nil {
			return err
		}
		if count != positions {
			return errors.New("unconfirmed serving position counters")
		}
	}
	var window model.TargetMetrics
	for _, t := range g.Snapshot().Targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		if t.State != model.Serving {
			continue
		}
		m, ok := g.MetricsForTarget(t.ID)
		if !ok || m.SafeReadBPS == nil || *m.SafeReadBPS <= 0 || m.SafeWriteBPS == nil || *m.SafeWriteBPS <= 0 || !recovery.Production(g, p, t.ID).Known {
			return errors.New("incomplete serving target traffic or budget")
		}
		if window.WindowEnd.IsZero() {
			window = m
		}
		if !m.Aligned(window) || m.WindowStart.Before(since) {
			return errors.New("misaligned or pre-event serving target window")
		}
	}
	return nil
}
