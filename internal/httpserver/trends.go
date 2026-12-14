package httpserver

import (
	"context"
	"errors"
	"net/url"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/history"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
)

func (q selection) historyOptions() history.Options {
	return history.Options{ClusterID: q.Get("cluster"), NodeID: q.Get("node"), WorkloadID: q.Get("workload"), AffectedOnly: q.Has("affectedOnly"), Offset: q.offset, Limit: q.limit}
}

// Keep the online comparison bounded to one baseline and one earlier
// observation. Both must pass the same store, policy and cluster checks.
func (s *Server) trends(ctx context.Context, v *view, c CaptureStatus) (history.Report, error) {
	count := 1
	if v.Has("before") {
		count++
	}
	return history.Query(ctx, v.policy, v.historyOptions(), count, func(ctx context.Context, i int) (*graph.Graph, string, error) {
		if i == count-1 {
			return v.index.graph, v.hash, nil
		}
		q := selection{Values: url.Values{"cluster": {v.snapshot.ClusterID}, "hash": {v.Get("before")}, "policyHash": {v.policyHash}}}
		prior, reason := s.readView(ctx, "trends", q, c)
		if reason != "" {
			return nil, "", errors.New(reason)
		}
		v.beforeHit = prior.cacheHit
		return prior.index.graph, prior.hash, nil
	})
}
