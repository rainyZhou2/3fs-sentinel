package httpserver

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/chainrisk"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
)

type page struct {
	Items  []any `json:"items"`
	Total  int   `json:"total"`
	Offset int   `json:"offset"`
	Limit  int   `json:"limit"`
}

// Artifacts retain their immutable keyed order. Count all matches but only
// expand graph relationships for rows in this page.
func paginate[T any](ctx context.Context, q selection, rows []T, match func(T) bool, display func(T) any) (page, error) {
	p := page{Items: make([]any, 0, q.limit), Offset: q.offset, Limit: q.limit}
	if match == nil {
		p.Total = len(rows)
		for i := min(p.Offset, len(rows)); i < len(rows) && len(p.Items) < p.Limit; i++ {
			if ctx.Err() != nil {
				return page{}, ctx.Err()
			}
			p.Items = append(p.Items, display(rows[i]))
		}
		return p, nil
	}
	for i, row := range rows {
		if i%1024 == 0 && ctx.Err() != nil {
			return page{}, ctx.Err()
		}
		if !match(row) {
			continue
		}
		if p.Total >= p.Offset && len(p.Items) < p.Limit {
			p.Items = append(p.Items, display(row))
		}
		p.Total++
	}
	return p, nil
}

func (q selection) matches(id string) bool {
	return q.accepts("id", id) && strings.Contains(id, q.Get("q"))
}
func (q selection) accepts(key, value string) bool { return !q.Has(key) || q.Get(key) == value }

func (v view) result(ctx context.Context, route string) (any, error) {
	s, q := v.snapshot, v.selection
	if route == "simulate" {
		return v.simulate(ctx)
	}
	if route == "nodes" {
		counts := make(map[string]int, len(s.Nodes))
		for _, target := range s.Targets {
			counts[target.NodeID]++
		}
		return paginate(ctx, q, s.Nodes, func(n model.ServiceNode) bool { return q.matches(n.ID) }, func(n model.ServiceNode) any {
			return map[string]any{"id": n.ID, "role": n.Role, "status": n.Status, "rack": n.Rack, "networkDomain": n.NetworkDomain,
				"targets": counts[n.ID], "configVersion": n.ConfigVersion, "complete": n.Quality.Complete}
		})
	}
	if route == "tables" {
		return paginate(ctx, q, s.ChainTables, func(t model.ChainTable) bool { return q.matches(t.ID) }, func(t model.ChainTable) any {
			return map[string]any{"id": t.ID, "version": t.Version, "chains": len(t.ChainIDs), "complete": t.Quality.Complete}
		})
	}
	g := v.index.graph
	switch route {
	case "overview", "risks":
		risks, err := (chainrisk.Analyzer{}).Analyze(ctx, g, v.policy)
		if err != nil {
			return nil, err
		}
		if route == "overview" {
			return v.overview(ctx, g, risks)
		}
		return paginate(ctx, q, risks, func(f model.Finding) bool {
			return q.matches(f.ChainID) && q.accepts("severity", f.Severity) && q.accepts("chain", f.ChainID) && q.accepts("reason", f.Reason)
		}, func(f model.Finding) any { return f })
	case "targets":
		return paginate(ctx, q, s.Targets, func(t model.Target) bool {
			return q.matches(t.ID) && q.accepts("node", t.NodeID) && q.accepts("state", string(t.State))
		}, func(t model.Target) any {
			return map[string]any{"id": t.ID, "nodeId": t.NodeID, "device": t.PhysicalDevice, "state": t.State, "rawPublicState": t.RawPublicState, "rawLocalState": t.RawLocalState, "complete": t.Quality.Complete, "chains": len(g.ChainsForTarget(t.ID)), "metricIssue": g.MetricIssue(t.ID)}
		})
	case "chains":
		var ids []string
		if q.Has("target") {
			ids = g.ChainsForTarget(q.Get("target"))
		}
		match := func(c model.Chain) bool {
			if !q.matches(c.ID) {
				return false
			}
			if q.Has("target") {
				if _, found := slices.BinarySearch(ids, c.ID); !found {
					return false
				}
			}
			return !q.Has("table") || slices.Contains(g.TablesForChain(c.ID), q.Get("table"))
		}
		if !q.Has("target") && !q.Has("table") && !q.Has("id") && !q.Has("q") {
			match = nil
		}
		return paginate(ctx, q, s.Chains, match, func(c model.Chain) any {
			states := make([]model.ServingState, len(c.OrderedTargetIDs))
			for i, id := range c.OrderedTargetIDs {
				target, _ := g.Target(id)
				states[i] = target.State
			}
			return map[string]any{"id": c.ID, "version": c.Version, "orderedTargetIds": c.OrderedTargetIDs, "states": states, "tables": g.TablesForChain(c.ID), "complete": c.Quality.Complete}
		})
	case "recoveries":
		return v.recoveries(ctx, g)
	}
	return nil, errors.New("unsupported view")
}

type riskGroup struct {
	Reason   string `json:"reason"`
	Severity string `json:"severity"`
	Count    int    `json:"count"`
}

func (v view) overview(ctx context.Context, g *graph.Graph, risks []model.Finding) (any, error) {
	s := v.snapshot
	positions, usable, err := g.PositionCoverage(ctx, v.policy)
	if err != nil {
		return nil, err
	}
	var counts model.ChainStateCount
	for _, t := range s.Targets {
		switch t.State {
		case model.Serving:
			counts.Serving++
		case model.Syncing:
			counts.Syncing++
		case model.Offline:
			counts.Offline++
		default:
			counts.Unknown++
		}
	}
	groups := []riskGroup{}
	byReason := map[string]int{}
	chains := map[string]bool{}
	for _, risk := range risks {
		chains[risk.ChainID] = true
		pos, ok := byReason[risk.Reason]
		if !ok {
			pos = len(groups)
			byReason[risk.Reason] = pos
			groups = append(groups, riskGroup{Reason: risk.Reason, Severity: risk.Severity})
		}
		groups[pos].Count++
	}
	sort.Slice(groups, func(i, j int) bool {
		a, b := groups[i], groups[j]
		if a.Severity != b.Severity {
			return a.Severity < b.Severity
		}
		if a.Count != b.Count {
			return a.Count > b.Count
		}
		return a.Reason < b.Reason
	})
	paths := []map[string]any{}
	for _, p := range s.Paths {
		if slices.Contains([]string{"ManagementPath", "MetadataPath", "DataPath", "ObservabilityPath"}, p.Path) {
			age := v.policy.Guardrails.SnapshotMaxAge
			usable := p.Quality.UsableAt(s.CreatedAt, age) && !p.ObservedAt.IsZero() && !p.ObservedAt.After(s.CreatedAt) && s.CreatedAt.Sub(p.ObservedAt) <= age
			paths = append(paths, map[string]any{"path": p.Path, "state": p.State, "observedAt": p.ObservedAt,
				"complete": p.Quality.Complete, "usableAtCapture": usable})
		}
	}
	return map[string]any{"nodes": len(s.Nodes), "targets": len(s.Targets), "chains": len(s.Chains), "tables": len(s.ChainTables),
		"targetStates": counts, "atRiskChains": len(chains), "riskGroups": groups, "findings": len(risks), "paths": paths,
		"recoveries": len(s.Recoveries), "unmeasuredSyncs": len(model.UnmeasuredSyncs(s.Targets, s.Recoveries)),
		"missing": len(s.MissingData), "positions": positions, "usablePositions": usable, "minServing": v.policy.Guardrails.MinServingTargetsPerChain,
		"requiredSpread": v.policy.RequiredSpread, "preferredSpread": v.policy.PreferredSpread}, nil
}

func (v view) recoveries(ctx context.Context, g *graph.Graph) (any, error) {
	tasks := v.snapshot.Recoveries
	results, err := (recovery.Analyzer{}).Analyze(ctx, g, v.policy, tasks)
	var budget *recovery.BudgetError
	if err != nil && !errors.As(err, &budget) {
		return nil, err
	}
	estimates := make(map[string]model.RecoveryResult, len(results))
	for _, r := range results {
		estimates[r.TaskID] = r
	}
	return paginate(ctx, v.selection, tasks, func(t model.RecoveryTask) bool { return v.matches(t.ID) }, func(t model.RecoveryTask) any {
		row := map[string]any{"id": t.ID, "source": t.SourceTargetID, "destination": t.DestinationTargetID, "networkPath": t.NetworkPathID, "pendingBytes": nil}
		if t.PendingSyncBytes != nil {
			row["pendingBytes"] = strconv.FormatUint(*t.PendingSyncBytes, 10)
		}
		if budget != nil {
			row["unavailable"] = budget.Reason
		} else {
			row["estimate"] = estimates[t.ID]
		}
		return row
	})
}

func (v view) simulate(ctx context.Context) (any, error) {
	action := v.action()
	result, err := v.projection.project(ctx, v.index, model.SimulationInput{
		SnapshotHash: v.hash, ChainConfigVersion: v.snapshot.ConfigVersion, PolicyHash: v.policyHash,
		Policy: v.policy, SimulatorVersion: simulator.Version, Actions: []model.Action{action},
	})
	if err != nil {
		return nil, err
	}
	blast := result.Candidate.Blast
	if blast == nil {
		return nil, errors.New("no impact projection")
	}
	impacts, err := paginate(ctx, v.selection, blast.ChainImpacts, nil, func(c model.ChainImpact) any { return c })
	if err != nil {
		return nil, err
	}
	return map[string]any{"action": action, "simulatorVersion": result.SimulatorVersion, "feasibleByModel": result.FeasibleByModel,
		"checks": result.Checks, "maintenance": result.Maintenance, "affectedChains": len(blast.AffectedChainIDs),
		"failedTargets": len(blast.FailedTargetIDs), "affectedTables": len(blast.AffectedTableIDs), "impacts": impacts,
		"atRiskBefore": result.Baseline.AtRiskChains, "atRiskAfter": result.Candidate.AtRiskChains}, nil
}
