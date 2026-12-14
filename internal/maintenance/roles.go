package maintenance

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

const (
	DefaultRoleLimit  = 32
	DefaultRoleBudget = 4096
	maxReplicaWidth   = 64
)

type Alternative struct {
	Status                string                   `json:"status"`
	Chains                []model.Chain            `json:"candidateChains,omitempty"`
	Hash                  string                   `json:"projectionHash,omitempty"`
	Checks                []model.FeasibilityCheck `json:"checks,omitempty"`
	TotalChains           int                      `json:"totalChains"`
	TotalGroups           int                      `json:"totalGroups"`
	UnevaluatedChains     int                      `json:"unevaluatedChains"`
	RejectedChains        int                      `json:"rejectedChains"`
	IncompleteProjections int                      `json:"incompleteProjections"`
	Offset                int                      `json:"offset"`
	NextOffset            int                      `json:"nextOffset,omitempty"`
	Groups                []RoleGroup              `json:"groups,omitempty"`
	Candidates            []RoleProjection         `json:"candidates,omitempty"`
}

type RoleGroup struct {
	Tables      []string       `json:"chainTables"`
	DomainKind  string         `json:"domainKind"`
	Domain      string         `json:"domain,omitempty"`
	Role        string         `json:"role"`
	Count       int            `json:"count"`
	Rejected    int            `json:"rejected"`
	Unevaluated int            `json:"unevaluated"`
	Conflicts   []RoleConflict `json:"conflicts"`
}

type RoleConflict struct {
	ChainID   string   `json:"chainId"`
	Version   string   `json:"version"`
	Target    string   `json:"targetId"`
	Reason    string   `json:"reason,omitempty"`
	Detail    string   `json:"detail,omitempty"`
	Current   []string `json:"current,omitempty"`
	Swap      []string `json:"swap,omitempty"`
	Alternate []string `json:"alternate,omitempty"`
}

type roleKey struct {
	chain    model.Chain
	tables   []string
	domain   string
	role     string
	position int
}

func compareGroup(a, b roleKey) int {
	return cmp.Or(slices.Compare(a.tables, b.tables), cmp.Compare(a.domain, b.domain), cmp.Compare(a.role, b.role))
}

// Keep every table reference but count each chain once, even if several
// versions of a table contain it. Page boundaries never affect the search.
func roleKeys(ctx context.Context, g *graph.Graph, b model.AnalysisBundle, domain string) ([]roleKey, error) {
	node := b.Maintenance.Nodes[0]
	keys := make([]roleKey, 0, b.Maintenance.RoleRisks)
	for _, id := range b.Candidate.Blast.AffectedChainIDs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c, _ := g.Chain(id)
		for _, pos := range []int{0, len(c.OrderedTargetIDs) - 1} {
			target, _ := g.Target(c.OrderedTargetIDs[pos])
			if target.NodeID != node {
				continue
			}
			value, _ := g.Domain(target.ID, domain)
			role := "Head"
			if pos > 0 {
				role = "Tail"
			}
			keys = append(keys, roleKey{c, g.TablesForChain(c.ID), value, role, pos})
			break
		}
	}
	if len(keys) != b.Maintenance.RoleRisks {
		return nil, fmt.Errorf("inconsistent maintenance role inventory")
	}
	slices.SortFunc(keys, func(a, b roleKey) int {
		return cmp.Or(compareGroup(a, b), cmp.Compare(a.chain.ID, b.chain.ID))
	})
	return keys, nil
}

// Members and versions stay fixed. The second plan tries a different
// internal position, then the other ordering of the two surviving ends.
func permutations(g *graph.Graph, p model.Policy, k roleKey) (model.Chain, model.Chain, string) {
	var first model.Chain
	var detail string
	ids := k.chain.OrderedTargetIDs
	for i := 1; i < len(ids)-1; i++ {
		c := model.Chain{ID: k.chain.ID, Version: k.chain.Version, OrderedTargetIDs: slices.Clone(ids)}
		c.OrderedTargetIDs[i], c.OrderedTargetIDs[k.position] = ids[k.position], ids[i]
		if err := g.ValidatePlacement(c, p); err != nil {
			if detail == "" {
				detail = err.Error()
			}
			continue
		}
		if first.ID != "" {
			return first, c, ""
		}
		first = c
	}
	if first.ID != "" {
		detail = ""
		c := first
		ids := slices.Clone(c.OrderedTargetIDs)
		ids[0], ids[len(ids)-1] = ids[len(ids)-1], ids[0]
		c.OrderedTargetIDs = ids
		if g.ValidatePlacement(c, p) == nil {
			return first, c, ""
		}
	}
	return first, first, detail
}

func reviewRoles(ctx context.Context, g *graph.Graph, p model.Policy, r Request, b model.AnalysisBundle, out *Schedule, evaluate roleEvaluator) (*Alternative, error) {
	domain := cmp.Or(p.PreferredSpread, p.RequiredSpread)
	keys, err := roleKeys(ctx, g, b, domain)
	if err != nil {
		return nil, err
	}
	a := &Alternative{Status: "BudgetExhausted", TotalChains: len(keys), Offset: r.RoleOffset}
	end := min(len(keys), r.RoleOffset+r.RoleLimit)
	if end < len(keys) {
		a.NextOffset = end
	}
	var plans [2][]model.Chain
	distinct := false
	for i := 0; i < len(keys); {
		k := keys[i]
		group := RoleGroup{Tables: k.tables, DomainKind: domain, Domain: k.domain, Role: k.role}
		a.TotalGroups++
		for ; i < len(keys) && compareGroup(k, keys[i]) == 0; i++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			key := keys[i]
			ids := key.chain.OrderedTargetIDs
			row := RoleConflict{ChainID: key.chain.ID, Version: key.chain.Version, Target: ids[key.position]}
			group.Count++
			switch {
			case out.ScreenedRoleChains >= r.MaxRoleChains:
				group.Unevaluated++
				row.Reason = "BudgetExhausted"
			case len(ids) > maxReplicaWidth:
				group.Unevaluated++
				row.Reason = "ReplicaWidthLimit"
				a.Status = row.Reason
			default:
				out.ScreenedRoleChains++
				row.Current = ids
				first, second, detail := permutations(g, p, key)
				if first.ID == "" {
					group.Rejected++
					row.Detail = detail
					row.Reason = "NoValidInternalSwap"
					if len(ids) < 3 {
						row.Reason = "NoInternalPosition"
					}
				} else {
					plans[0] = append(plans[0], first)
					plans[1] = append(plans[1], second)
					row.Swap = first.OrderedTargetIDs
					if !slices.Equal(row.Swap, second.OrderedTargetIDs) {
						row.Alternate = second.OrderedTargetIDs
						distinct = true
					}
				}
			}
			if i >= r.RoleOffset && i < end {
				group.Conflicts = append(group.Conflicts, row)
			}
		}
		a.UnevaluatedChains += group.Unevaluated
		a.RejectedChains += group.Rejected
		if len(group.Conflicts) > 0 {
			a.Groups = append(a.Groups, group)
		}
	}
	if a.RejectedChains > 0 {
		a.Status = "NoValidInternalSwap"
		return a, nil
	}
	if a.UnevaluatedChains > 0 {
		return a, nil
	}
	if r.RoleOffset == 0 && end == len(keys) {
		a.Chains = plans[0]
	}
	for i, plan := range plans {
		if i == 1 && !distinct {
			break
		}
		candidate, err := projectRolePlan(g, r, b, plan, i, evaluate, out)
		if err != nil {
			return nil, err
		}
		a.Candidates = append(a.Candidates, candidate)
		if candidate.Status == "BudgetExhausted" {
			a.IncompleteProjections++
		}
	}
	main := a.Candidates[0]
	a.Status, a.Hash, a.Checks = main.Status, main.Hash, main.Checks
	return a, nil
}
