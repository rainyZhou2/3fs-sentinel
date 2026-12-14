package httpserver

import (
	"context"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

// A replica retains at most one immutable graph and one projection. No
// readiness, policy selection, approval or freshness decision is cached.
type queryIndex struct {
	hash          string
	until         time.Time
	snapshot      *model.ClusterSnapshot
	graph         *graph.Graph
	simulationKey string
	simulation    model.AnalysisBundle
}

func (s *Server) indexFor(ctx context.Context, path string, m artifact.Manifest, limits artifact.Limits) (*queryIndex, bool, error) {
	select {
	case s.loading <- struct{}{}:
		defer func() { <-s.loading }()
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
	if idx := s.index; idx != nil && idx.hash == m.ContentHash && time.Now().Before(idx.until) {
		if err := artifact.VerifySections(ctx, path, m); err != nil {
			s.index = nil
			return nil, false, err
		}
		return idx, true, nil
	}
	s.index = nil
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	snap, _, err := s.config.Store.GetSnapshot(m.ContentHash, limits)
	if err != nil {
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	g, err := graph.Build(snap)
	if err != nil {
		return nil, false, err
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	s.index = &queryIndex{hash: m.ContentHash, until: time.Now().Add(2 * time.Minute), snapshot: snap, graph: g}
	return s.index, false, nil
}

// Only the single simulation worker reads or replaces a cached projection.
func (idx *queryIndex) project(ctx context.Context, input model.SimulationInput) (model.AnalysisBundle, error) {
	key, err := model.CanonicalHash(input)
	if err != nil {
		return model.AnalysisBundle{}, err
	}
	if key == idx.simulationKey {
		return idx.simulation, nil
	}
	result, err := (simulator.Simulator{}).Simulate(ctx, idx.snapshot, input)
	if err == nil && ctx.Err() == nil {
		idx.simulationKey, idx.simulation = key, result
	}
	return result, err
}
