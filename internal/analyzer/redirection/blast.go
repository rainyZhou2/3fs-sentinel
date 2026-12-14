package redirection

import (
	"context"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/blastradius"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func (a Analyzer) AnalyzeBlast(ctx context.Context, g *graph.Graph, policy model.Policy, blast model.BlastRadius) (model.RedirectionResult, error) {
	return a.analyze(ctx, g, policy, blast)
}

func (a Analyzer) AnalyzeResource(ctx context.Context, g *graph.Graph, policy model.Policy, kind, resourceID string) (model.RedirectionResult, error) {
	blast, err := (blastradius.Analyzer{}).Analyze(ctx, g, policy, kind, resourceID)
	if err != nil {
		return model.RedirectionResult{}, err
	}
	return a.analyze(ctx, g, policy, blast)
}
