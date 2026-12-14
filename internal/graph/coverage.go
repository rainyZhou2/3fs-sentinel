package graph

import (
	"context"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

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
