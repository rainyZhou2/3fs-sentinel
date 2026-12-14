package httpserver

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

const (
	currentIndex  = "current"
	historyIndex  = "history"
	indexLifetime = 2 * time.Minute
)

type queryIndex struct {
	hash     string
	until    time.Time
	bytes    int64
	snapshot *model.ClusterSnapshot
	graph    *graph.Graph
}

type indexLoad struct {
	done  chan struct{}
	index *queryIndex
	err   error
}

type indexCache struct {
	mu    sync.Mutex
	pools map[string]*indexPool
	loads map[string]*indexLoad
}

// We charge verified section bytes, not a guess at retained Go heap. Pools
// have independent budgets so browsing old snapshots cannot evict live ones.
type indexPool struct {
	slots         int
	budget, bytes int64
	entries       []*queryIndex
}

func newIndexCache() *indexCache {
	c := &indexCache{pools: map[string]*indexPool{}, loads: map[string]*indexLoad{}}
	for _, scope := range []string{currentIndex, historyIndex} {
		c.pools[scope] = &indexPool{slots: 2, budget: 192 << 20}
	}
	return c
}

func (p *indexPool) remove(i int) {
	p.bytes -= p.entries[i].bytes
	p.entries = slices.Delete(p.entries, i, i+1)
}

func (p *indexPool) lookup(hash string, now time.Time) *queryIndex {
	var found *queryIndex
	for i := len(p.entries) - 1; i >= 0; i-- {
		idx := p.entries[i]
		if !now.Before(idx.until) {
			p.remove(i)
			continue
		}
		if idx.hash == hash {
			found = idx
			p.remove(i)
		}
	}
	if found != nil {
		p.admit(found)
	}
	return found
}

func (p *indexPool) admit(idx *queryIndex) bool {
	if idx.bytes > p.budget || p.slots < 1 {
		return false
	}
	for len(p.entries) >= p.slots || p.bytes > p.budget-idx.bytes {
		p.remove(0)
	}
	p.entries = append(p.entries, idx)
	p.bytes += idx.bytes
	return true
}

func (s *Server) invalidateIndex(hash string) {
	s.cache.mu.Lock()
	defer s.cache.mu.Unlock()
	for scope, p := range s.cache.pools {
		for i, idx := range p.entries {
			if idx.hash == hash {
				p.remove(i)
				s.metrics.usage(scope, p)
				break
			}
		}
	}
}

func (s *Server) lookup(scope, hash string) (*queryIndex, *indexLoad, bool) {
	s.cache.mu.Lock()
	defer s.cache.mu.Unlock()
	p := s.cache.pools[scope]
	idx := p.lookup(hash, time.Now())
	s.metrics.usage(scope, p)
	if idx != nil {
		return idx, nil, false
	}
	if running := s.cache.loads[hash]; running != nil {
		return nil, running, false
	}
	load := &indexLoad{done: make(chan struct{})}
	s.cache.loads[hash] = load
	return nil, load, true
}

type indexRequest struct {
	route, scope, path string
	manifest           artifact.Manifest
	bytes              int64
}

func (s *Server) buildIndex(ctx context.Context, req indexRequest) (*queryIndex, error) {
	// At most one cold decode and graph build per replica. Verified cache
	// reads do not hold or wait for this permit.
	select {
	case s.loading <- struct{}{}:
		defer func() { <-s.loading }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	started := time.Now()
	defer func() { s.metrics.build.WithLabelValues(req.route, req.scope).Observe(time.Since(started).Seconds()) }()
	snap, _, err := artifact.ReadSnapshotAt(ctx, req.path, req.manifest.ContentHash, artifact.DefaultLimits())
	if err != nil {
		return nil, err
	}
	s.metrics.verified.WithLabelValues(req.route, req.scope).Add(float64(req.bytes))
	g, err := graph.Build(snap)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &queryIndex{hash: req.manifest.ContentHash, until: time.Now().Add(indexLifetime), bytes: req.bytes, snapshot: snap, graph: g}, nil
}

func (s *Server) indexFor(ctx context.Context, req indexRequest) (*queryIndex, bool, error) {
	outcome := "error"
	defer func() { s.metrics.lookups.WithLabelValues(req.route, req.scope, outcome).Inc() }()
	hash := req.manifest.ContentHash
	// One handoff if the owner disconnects or a cached index expires while
	// its bytes are being verified. A canceled waiter never cancels the owner.
	for range 2 {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		idx, load, owner := s.lookup(req.scope, hash)
		if owner {
			built, err := s.buildIndex(ctx, req)
			s.cache.mu.Lock()
			if err == nil {
				p := s.cache.pools[req.scope]
				outcome = "rebuilt"
				if !p.admit(built) {
					outcome = "bypass"
				}
				s.metrics.usage(req.scope, p)
			}
			load.index, load.err = built, err
			delete(s.cache.loads, hash)
			close(load.done)
			s.cache.mu.Unlock()
			return built, false, err
		}
		if load != nil {
			select {
			case <-ctx.Done():
				return nil, false, ctx.Err()
			case <-load.done:
			}
			if errors.Is(load.err, context.Canceled) || errors.Is(load.err, context.DeadlineExceeded) {
				continue
			}
			if load.err != nil {
				return nil, false, load.err
			}
			idx = load.index
		}
		if err := artifact.VerifySections(ctx, req.path, req.manifest); err != nil {
			if ctx.Err() == nil {
				s.invalidateIndex(hash)
			}
			return nil, false, err
		}
		s.metrics.verified.WithLabelValues(req.route, req.scope).Add(float64(req.bytes))
		if !time.Now().Before(idx.until) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		outcome = "hit"
		if load != nil {
			outcome = "shared"
		}
		return idx, true, nil
	}
	return nil, false, errors.New("snapshot index unavailable within retry budget")
}
