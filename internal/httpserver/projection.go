package httpserver

import (
	"context"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
)

// Only the simulation worker reads or replaces this single projection,
// regardless of the number of cached graphs.
type projectionCache struct {
	key    string
	until  time.Time
	result model.AnalysisBundle
}

func (p *projectionCache) project(ctx context.Context, idx *queryIndex, input model.SimulationInput) (model.AnalysisBundle, error) {
	key, err := model.CanonicalHash(input)
	if err != nil {
		return model.AnalysisBundle{}, err
	}
	if key == p.key && p.until == idx.until && time.Now().Before(p.until) {
		return p.result, nil
	}
	*p = projectionCache{}
	result, err := (simulator.Simulator{}).Simulate(ctx, idx.snapshot, input)
	if err == nil && ctx.Err() == nil && time.Now().Before(idx.until) {
		*p = projectionCache{key: key, until: idx.until, result: result}
	}
	return result, err
}
