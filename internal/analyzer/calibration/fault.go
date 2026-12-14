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

// Admin fingerprints include state and may change when a target goes offline.
// Check the provenance of each capture independently before relaxing placement.
func faultAuthority(ctx context.Context, g *graph.Graph, p model.Policy, after time.Time) error {
	s := g.Snapshot()
	caps := s.Capabilities
	if _, err := model.CanonicalVersion(s.ConfigVersion); err != nil || caps.ConfigVersion != s.ConfigVersion || s.ConfigChangedDuringCapture || !caps.ChainVersionCapture || len(s.ChainTables) == 0 || len(s.Chains) == 0 {
		return errors.New("unconfirmed configuration or chain inventory")
	}
	if !model.ValidTopologyFingerprint(caps.TopologyFingerprint) || !caps.HasTopologyRPCs() {
		return errors.New("unconfirmed management fingerprint or RPC coverage")
	}
	valid := func(q model.DataQuality, source string) bool {
		return q.Source == source && q.ObservedAt.After(after) && q.UsableAt(s.CreatedAt, p.Guardrails.SnapshotMaxAge)
	}
	management := false
	for _, path := range s.Paths {
		if path.Path == "ManagementPath" {
			management = path.State == "Healthy" && path.ObservedAt.Equal(path.Quality.ObservedAt) && valid(path.Quality, "admin")
		}
		if path.Quality.Source == "telemetry" && path.Quality.RawReference != "" && path.Quality.RawReference != caps.TopologyFingerprint {
			return errors.New("telemetry bound to another topology")
		}
	}
	if !management {
		return errors.New("unconfirmed management path")
	}
	for _, t := range s.Targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, ok := g.Node(t.NodeID)
		if !ok || !strings.EqualFold(n.Role, "storage") || n.ConfigVersion != s.ConfigVersion || !valid(n.Quality, "admin_cli/list-nodes") {
			return errors.New("unconfirmed storage node")
		}
		if !valid(t.Quality, "admin_cli/list-targets") || t.DiskIndex == nil || *t.DiskIndex < 0 || after.IsZero() && t.PhysicalDevice == "" {
			return errors.New("unconfirmed target state or disk slot")
		}
	}
	for _, c := range s.Chains {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !valid(c.Quality, "admin_cli/list-chains") {
			return errors.New("unconfirmed chain version")
		}
	}
	for _, table := range s.ChainTables {
		if !valid(table.Quality, "admin_cli/list-chain-tables") {
			return errors.New("unconfirmed chain table version")
		}
	}
	return nil
}

func faultGaps(post *graph.Graph, p model.Policy, event time.Time, lost map[string]bool) (map[string]bool, string) {
	s := post.Snapshot()
	if s.Quality.Complete || len(s.MissingData) == 0 {
		return nil, "unexplained snapshot quality"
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
