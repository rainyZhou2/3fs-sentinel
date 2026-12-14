package graph

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type measurementContract struct {
	Target, Chain, Query, Source, Mapping, Schema, Aggregation, InstanceSet string
	Window                                                                  time.Duration
}

func contract(m model.TargetMetrics) measurementContract {
	c := measurementContract{Target: m.TargetID, Chain: m.ChainID, Query: m.QueryID, Source: m.Quality.Source, Mapping: m.Quality.MappingVersion, Schema: m.SchemaVersion, Aggregation: m.Aggregation, Window: m.WindowEnd.Sub(m.WindowStart)}
	// Other sources may use RawReference for an individual capture.
	if m.Quality.Source == "clickhouse" {
		c.InstanceSet = m.Quality.RawReference
	}
	return c
}

// Keep rejected identities for diagnostics only. Reconciliation has sorted
// the private rows and compacted the latest positions into their prefix.
func (g *Graph) retainRejectedContract(id string) {
	if g.rejected == nil {
		g.rejected = make(map[string][]measurementContract)
	}
	var previous string
	for i, m := range g.metrics[id] {
		if i > 0 && m.ChainID <= previous {
			break
		}
		g.rejected[id] = append(g.rejected[id], contract(m))
		previous = m.ChainID
	}
}

// Reconciliation can replace the target query ID with a derived sum.
// Compare the underlying positions as well as the effective target total.
func (g *Graph) SameTrafficContract(other *Graph, target string) bool {
	return slices.Equal(g.rejected[target], other.rejected[target]) && slices.EqualFunc(g.metrics[target], other.metrics[target], func(a, b model.TargetMetrics) bool { return contract(a) == contract(b) })
}

func (g *Graph) MeasurementHash(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	sum := sha256.New()
	enc := json.NewEncoder(sum)
	for _, id := range slices.Sorted(maps.Keys(g.metrics)) {
		for _, c := range g.rejected[id] {
			if err := enc.Encode(c); err != nil {
				return "", err
			}
		}
		// ReconcileTraffic keeps the latest row per position in chain order.
		for _, m := range g.metrics[id] {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			if err := enc.Encode(contract(m)); err != nil {
				return "", err
			}
		}
	}
	return "sha256:" + hex.EncodeToString(sum.Sum(nil)), ctx.Err()
}
