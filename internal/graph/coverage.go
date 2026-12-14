package graph

import (
	"context"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

// A target total can stand in for a single position in a legacy forecast,
// but field evidence requires a counter bound to the actual chain.
func (g *Graph) ClickHousePositions(ctx context.Context, p model.Policy) (int, error) {
	count := 0
	for _, c := range g.snapshot.Chains {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		for _, id := range c.OrderedTargetIDs {
			t, _ := g.Target(id)
			if t.State != model.Serving {
				continue
			}
			m, ok := g.MetricsForChainTarget(c.ID, id)
			if ok && m.ChainID == c.ID && m.SchemaVersion == "3fs-counters-v1" && m.QueryID == "target-io-v1" && m.Quality.Source == "clickhouse" && m.Aggregation == "counter_delta_per_second_sum" && m.UsableAt(g.snapshot.CreatedAt, p) {
				count++
			}
		}
	}
	return count, nil
}

// All serving positions must share a window with their target total and one another.
func (g *Graph) PositionCoverage(ctx context.Context, p model.Policy) (positions, usable int, err error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	var window model.TargetMetrics
	for _, chain := range g.snapshot.Chains {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		for _, id := range chain.OrderedTargetIDs {
			t, _ := g.Target(id)
			if t.State != model.Serving {
				continue
			}
			positions++
			metric, ok := g.MetricsForChainTarget(chain.ID, id)
			total, hasTotal := g.MetricsForTarget(id)
			if !ok || !hasTotal || !metric.UsableAt(g.snapshot.CreatedAt, p) || !total.UsableAt(g.snapshot.CreatedAt, p) || !metric.Aligned(total) {
				continue
			}
			if window.WindowEnd.IsZero() {
				window = metric
			}
			if window.Aligned(metric) {
				usable++
			}
		}
	}

	return positions, usable, nil
}
