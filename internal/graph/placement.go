package graph

import (
	"fmt"
	"slices"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func (g *Graph) ValidatePlacement(chain model.Chain, p model.Policy) error {
	original, ok := g.Chain(chain.ID)
	if !ok || original.Version != chain.Version || chain.ChunkLevelVerified || len(original.OrderedTargetIDs) != len(chain.OrderedTargetIDs) {
		return fmt.Errorf("candidate %q must preserve chain identity, version and length", chain.ID)
	}
	for _, kind := range []string{"node", "ssd", p.RequiredSpread} {
		if !g.Spread(chain.OrderedTargetIDs, kind) {
			return fmt.Errorf("candidate %q violates %s spread", chain.ID, kind)
		}
	}
	for i, id := range chain.OrderedTargetIDs {
		t, ok := g.Target(id)
		if !ok || t.State != model.Serving || !t.Quality.UsableAt(g.snapshot.CreatedAt, p.Guardrails.SnapshotMaxAge) {
			return fmt.Errorf("candidate %q target %q is unavailable", chain.ID, id)
		}
		old, _ := g.Target(original.OrderedTargetIDs[i])
		if old.ID == id {
			continue
		}
		from, to := g.nodes[old.NodeID], g.nodes[t.NodeID]
		a, b := slices.Clone(from.Tags), slices.Clone(to.Tags)
		sort.Strings(a)
		sort.Strings(b)
		if from.TagSetHash != to.TagSetHash || from.Role != to.Role || !slices.Equal(a, b) {
			return fmt.Errorf("candidate %q changes node role or tag boundary", chain.ID)
		}
	}
	return nil
}
