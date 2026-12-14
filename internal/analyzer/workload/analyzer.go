package workload

import (
	"context"
	"slices"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Analyzer struct{}

func (Analyzer) Analyze(ctx context.Context, s *model.ClusterSnapshot, findings []model.Finding) ([]model.WorkloadFinding, error) {
	if err := CheckBudget(ctx, s); err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(s.Workloads, func(w model.WorkloadRecord) bool { return w.SLOBreached == model.SLOBreached }) {
		return nil, nil
	}
	tables := map[string]model.ChainTable{}
	ambiguous := map[string]bool{}
	for _, table := range s.ChainTables {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		_, exists := tables[table.ID]
		ambiguous[table.ID] = exists
		tables[table.ID] = table
	}
	chains := make(map[string]*model.Chain, len(s.Chains))
	for i := range s.Chains {
		chain := &s.Chains[i]
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		chains[chain.ID] = chain
	}
	metrics := map[string]model.TargetMetrics{}
	for _, m := range s.Metrics {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if m.ChainID == "" && m.WindowEnd.After(metrics[m.TargetID].WindowEnd) {
			metrics[m.TargetID] = m
		}
	}
	endpoints := map[string][]string{}
	for _, task := range s.Recoveries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		endpoints[task.ID] = []string{task.SourceTargetID, task.DestinationTargetID}
	}
	byTarget, byChain := map[string][]*model.Finding{}, map[string][]*model.Finding{}
	for i := range findings {
		f := &findings[i]
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if f.ChainID != "" {
			byChain[f.ChainID] = append(byChain[f.ChainID], f)
		}
		switch f.ResourceKind {
		case "Target":
			byTarget[f.ResourceID] = append(byTarget[f.ResourceID], f)
		case "RecoveryTask":
			for _, id := range endpoints[f.ResourceID] {
				byTarget[id] = append(byTarget[id], f)
			}
		}
	}
	records := slices.Clone(s.Workloads)
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	var budget linkBudget
	var out []model.WorkloadFinding
	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if record.SLOBreached != model.SLOBreached {
			continue
		}
		result := model.WorkloadFinding{WorkloadID: record.ID, Level: model.Observed, Summary: "workload SLO breach observed"}
		table, found := tables[record.ChainTableID]
		if !record.MappingTrusted || !record.Quality.Complete || !found || ambiguous[table.ID] || !table.Quality.Complete {
			result.Summary = "workload SLO breach observed with unknown or ambiguous storage mapping"
			out = append(out, result)
			continue
		}
		linked := map[string]bool{}
		for _, chainID := range table.ChainIDs {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			chain := chains[chainID]
			if chain == nil || !chain.Quality.Complete {
				continue
			}
			observed := chain.Quality.ObservedAt
			if !observed.Before(record.WindowStart) && !observed.After(record.WindowEnd) {
				for _, f := range byChain[chainID] {
					if err := budget.link(ctx, linked, f.ID); err != nil {
						return nil, err
					}
				}
			}
			for _, id := range chain.OrderedTargetIDs {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				m := metrics[id]
				if !m.Quality.Complete || !record.WindowEnd.After(m.WindowStart) || !record.WindowStart.Before(m.WindowEnd) {
					continue
				}
				for _, f := range byTarget[id] {
					if err := budget.link(ctx, linked, f.ID); err != nil {
						return nil, err
					}
					if (f.Reason == "ReadHotspotRisk" || f.Reason == "WriteHotspotRisk") && slices.Contains(f.Evidence, model.MetricEstimated) && len(s.Recoveries) == 0 {
						result.Level = model.ContributingFactor
					}
				}
			}
		}
		for id := range linked {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			result.FindingIDs = append(result.FindingIDs, id)
		}
		sort.Strings(result.FindingIDs)
		if result.Level == model.ContributingFactor {
			result.Summary = "mapped storage load exceeded policy during the workload window"
		} else if len(result.FindingIDs) > 0 {
			result.Level = model.Correlated
			result.Summary = "mapped storage findings overlap the workload window"
		}
		out = append(out, result)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
