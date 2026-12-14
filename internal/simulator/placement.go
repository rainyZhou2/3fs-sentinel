package simulator

import (
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type transfer struct {
	chain, from, to string
}

func applyPlacement(s *model.ClusterSnapshot, g *graph.Graph, p model.Policy, action model.Action) error {
	for _, table := range action.CandidateTables {
		found := false
		for _, old := range s.ChainTables {
			if old.ID == table.ID && old.Version == table.Version && slices.Equal(old.ChainIDs, table.ChainIDs) {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("candidate must preserve table identity, version and chain references")
		}
	}
	candidates := slices.Clone(action.CandidateChains)
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].ID < candidates[j].ID })
	replacements := map[string]model.Chain{}
	var moves []transfer
	for _, c := range candidates {
		if err := g.ValidatePlacement(c, p); err != nil {
			return err
		}
		old, _ := g.Chain(c.ID)
		c.Quality = old.Quality
		c.PreferredTargetIDs = slices.Clone(old.PreferredTargetIDs)
		for i, id := range old.OrderedTargetIDs {
			if next := c.OrderedTargetIDs[i]; next != id {
				moves = append(moves, transfer{c.ID, id, next})
				for j, preferred := range old.PreferredTargetIDs {
					if preferred == id {
						c.PreferredTargetIDs[j] = next
					}
				}
			}
		}
		replacements[c.ID] = c
	}
	if len(moves) == 0 {
		return fmt.Errorf("candidate has no placement changes")
	}
	for i, chain := range s.Chains {
		if c, ok := replacements[chain.ID]; ok {
			s.Chains[i] = c
		}
	}
	projectTransfers(s, g, p, moves)
	return nil
}

// A position carries its observed chain traffic. Capacity and independent
// background traffic remain on the physical target.
func projectTransfers(s *model.ClusterSnapshot, g *graph.Graph, p model.Policy, moves []transfer) {
	type change struct{ read, write float64 }
	changes := map[string]change{}
	type key struct{ chain, target string }
	moved := map[key]string{}
	scoped := map[key]bool{}
	var window model.TargetMetrics
	valid := true
	for _, move := range moves {
		moved[key{move.chain, move.from}] = move.to
		m, ok := g.MetricsForChainTarget(move.chain, move.from)
		if window.WindowEnd.IsZero() {
			window = m
		}
		if !ok || !m.UsableAt(s.CreatedAt, p) || !window.Aligned(m) {
			valid = false
			continue
		}
		for _, id := range []string{move.from, move.to} {
			base, ok := g.MetricsForTarget(id)
			if !ok || !base.UsableAt(s.CreatedAt, p) || !base.Aligned(m) {
				valid = false
				continue
			}
			sign := 1.0
			if id == move.from {
				sign = -1
			}
			d := changes[id]
			d.read += sign * *m.ReadBPS
			d.write += sign * *m.WriteBPS
			changes[id] = d
		}
	}
	var derived []model.TargetMetrics
	for i := range s.Metrics {
		m := &s.Metrics[i]
		if m.ChainID != "" {
			k := key{m.ChainID, m.TargetID}
			scoped[k] = true
			if next, ok := moved[k]; ok {
				m.TargetID = next
				m.SafeReadBPS = nil
				m.SafeWriteBPS = nil
				m.BackgroundRead = nil
				m.BackgroundWrite = nil
			}
			continue
		}
		delta, changed := changes[m.TargetID]
		if !changed || !window.Aligned(*m) || m.ReadBPS == nil || m.WriteBPS == nil {
			continue
		}
		read, write := *m.ReadBPS+delta.read, *m.WriteBPS+delta.write
		if min(read, write) < 0 || math.IsInf(read, 0) || math.IsInf(write, 0) || math.IsNaN(read) || math.IsNaN(write) {
			valid = false
			continue
		}
		m.ReadBPS, m.WriteBPS = &read, &write
	}
	for id := range changes {
		chains := g.ChainsForTarget(id)
		if len(chains) != 1 {
			continue
		}
		k := key{chains[0], id}
		if scoped[k] {
			continue
		}
		m, ok := g.MetricsForTarget(id)
		if !ok {
			valid = false
			continue
		}
		m.ChainID = k.chain
		if next, ok := moved[k]; ok {
			m.TargetID = next
		}
		m.BackgroundRead, m.BackgroundWrite, m.SafeReadBPS, m.SafeWriteBPS = nil, nil, nil, nil
		derived = append(derived, m)
	}
	sort.Slice(derived, func(i, j int) bool {
		if derived[i].TargetID != derived[j].TargetID {
			return derived[i].TargetID < derived[j].TargetID
		}
		return derived[i].ChainID < derived[j].ChainID
	})
	s.Metrics = append(s.Metrics, derived...)
	if !valid {
		s.MissingData = append(s.MissingData, model.MissingData{Source: "placement", Field: "chain traffic", Reason: "missing or inconsistent per-position load"})
		for i := range s.Metrics {
			s.Metrics[i].Quality.Complete = false
		}
	}
}
