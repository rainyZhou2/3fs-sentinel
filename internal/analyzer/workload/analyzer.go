package workload

import (
	"context"
	"slices"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Analyzer struct{}

func (Analyzer) Analyze(ctx context.Context, s *model.ClusterSnapshot, findings []model.Finding) ([]model.WorkloadFinding, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(s.Workloads) == 0 {
		return nil, nil
	}
	tables := map[string]model.ChainTable{}
	ambiguous := map[string]bool{}
	for _, table := range s.ChainTables {
		_, exists := tables[table.ID]
		ambiguous[table.ID] = exists
		tables[table.ID] = table
	}
	chains := map[string]model.Chain{}
	for _, chain := range s.Chains {
		chains[chain.ID] = chain
	}
	metrics := map[string]model.TargetMetrics{}
	for _, m := range s.Metrics {
		if m.ChainID == "" && m.WindowEnd.After(metrics[m.TargetID].WindowEnd) {
			metrics[m.TargetID] = m
		}
	}
	endpoints := map[string][]string{}
	for _, task := range s.Recoveries {
		endpoints[task.ID] = []string{task.SourceTargetID, task.DestinationTargetID}
	}
	byTarget, byChain := map[string][]model.Finding{}, map[string][]model.Finding{}
	for _, f := range findings {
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
	var out []model.WorkloadFinding
	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !record.SLOBreached {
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
			if !chain.Quality.Complete {
				continue
			}
			observed := chain.Quality.ObservedAt
			if !observed.Before(record.WindowStart) && !observed.After(record.WindowEnd) {
				for _, f := range byChain[chainID] {
					linked[f.ID] = true
				}
			}
			for _, id := range chain.OrderedTargetIDs {
				m := metrics[id]
				if !m.Quality.Complete || !record.WindowEnd.After(m.WindowStart) || !record.WindowStart.Before(m.WindowEnd) {
					continue
				}
				for _, f := range byTarget[id] {
					linked[f.ID] = true
					if (f.Reason == "ReadHotspotRisk" || f.Reason == "WriteHotspotRisk") && slices.Contains(f.Evidence, model.MetricEstimated) && len(s.Recoveries) == 0 {
						result.Level = model.ContributingFactor
					}
				}
			}
		}
		for id := range linked {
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
	return out, nil
}
