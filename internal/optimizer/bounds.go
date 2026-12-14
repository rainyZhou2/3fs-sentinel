package optimizer

import (
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type pair struct{ from, to string }
type peak struct {
	key   pair
	value float64
}
type scoreIndex struct {
	pairs     map[pair]int
	redirects []peak
	loads     []peak
}

func (idx *scoreIndex) build(pairs map[pair]int, redirects map[pair][2]float64, loads []model.TargetLoad) {
	idx.pairs = pairs
	for key, traffic := range redirects {
		idx.redirects = append(idx.redirects, peak{key, max(traffic[0], traffic[1])})
	}
	for _, load := range loads {
		idx.loads = append(idx.loads, peak{pair{to: load.TargetID}, load.Utilization.Upper})
	}
	for _, list := range [][]peak{idx.redirects, idx.loads} {
		sort.Slice(list, func(i, j int) bool { return list[i].value > list[j].value })
	}
}

// Unchanged targets and failure routes give lower bounds without subtracting
// floating point traffic. Only full simulations may select a candidate.
func (idx scoreIndex) bound(g *graph.Graph, base Score, changes []model.Chain) Score {
	value := Score{SharedRecoveryPairs: base.SharedRecoveryPairs}
	diff := map[pair]int{}
	affected := map[string]bool{}
	routes := map[pair]bool{}
	for _, next := range changes {
		old, _ := g.Chain(next.ID)
		for i, from := range old.OrderedTargetIDs {
			to := next.OrderedTargetIDs[i]
			if from != to {
				affected[from], affected[to] = true, true
				value.Changes++
			}
			if i > 0 {
				diff[pair{old.OrderedTargetIDs[i-1], from}]--
				diff[pair{next.OrderedTargetIDs[i-1], to}]++
			}
			node, _ := g.Target(from)
			for j, target := range old.OrderedTargetIDs {
				if i != j {
					routes[pair{node.NodeID, target}] = true
				}
			}
		}
	}
	for key, delta := range diff {
		n := idx.pairs[key]
		value.SharedRecoveryPairs += delta*n + delta*(delta-1)/2
	}
	for _, p := range idx.loads {
		if !affected[p.key.to] {
			value.PeakUtilization = p.value
			break
		}
	}
	for _, p := range idx.redirects {
		if !routes[p.key] {
			value.PeakRedirectedReadBPS = p.value
			break
		}
	}
	return value
}
