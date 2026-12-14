package snapshot

import (
	"slices"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func reconcileEvidence(s *model.ClusterSnapshot) {
	targets := make(map[string]model.Target, len(s.Targets))
	for _, t := range s.Targets {
		targets[t.ID] = t
	}
	chains := map[string]model.Chain{}
	counts := map[string]int{}
	for _, m := range s.Metrics {
		if m.ChainID != "" {
			chains[m.ChainID] = model.Chain{}
		}
	}
	for _, task := range s.Recoveries {
		if e := task.Evidence; e != nil {
			chains[e.ChainID] = model.Chain{}
		}
	}
	for _, c := range s.Chains {
		if _, ok := chains[c.ID]; ok {
			chains[c.ID] = c
		}
		for _, id := range c.OrderedTargetIDs {
			counts[id]++
		}
	}
	rows := map[string][]model.TargetMetrics{}
	aggregates := map[string]int{}
	promoted := map[string]int{}
	valid := s.Metrics[:0]
	for _, m := range s.Metrics {
		if _, ok := targets[m.TargetID]; !ok || m.ChainID != "" && !slices.Contains(chains[m.ChainID].OrderedTargetIDs, m.TargetID) {
			conflict(s, m.Quality.Source, m.TargetID, "metricMembership")
			continue
		}
		if i, ok := aggregates[m.TargetID]; m.ChainID == "" && (!ok || m.WindowEnd.After(valid[i].WindowEnd)) {
			aggregates[m.TargetID] = len(valid)
		}
		valid = append(valid, m)
		rows[m.TargetID] = append(rows[m.TargetID], m)
	}
	s.Metrics = valid
	reconcileRecoveries(s, targets, chains)
	for _, t := range s.Targets {
		latest, reason := model.ReconcileTraffic(rows[t.ID], counts[t.ID], s.CreatedAt)
		if reason != "" {
			s.MissingData = append(s.MissingData, model.MissingData{Source: "snapshot-builder", Resource: t.ID, Field: "chainTraffic", Reason: reason})
			continue
		}
		// Only the latest reconciled total (including its position inputs) bounds a new capture.
		if len(latest) > 0 {
			expiry := latest[0].Quality.StaleAfter
			if !expiry.IsZero() && expiry.Before(s.Quality.StaleAfter) {
				s.Quality.StaleAfter = expiry
			}
		}
		if len(latest) < 2 {
			continue
		}
		if i, ok := aggregates[t.ID]; ok {
			s.Metrics[i] = latest[0]
		} else {
			s.Metrics = append(s.Metrics, latest[0])
			promoted[t.ID] = len(s.Metrics) - 1
		}
	}

	// Single-chain legacy inputs may carry physical budgets on the only
	// position. Once promoted, store them solely on the target total.
	for i := range s.Metrics {
		m := &s.Metrics[i]
		j, ok := promoted[m.TargetID]
		if m.ChainID != "" && counts[m.TargetID] == 1 && ok && m.Aligned(s.Metrics[j]) {
			m.SafeReadBPS, m.SafeWriteBPS, m.BackgroundRead, m.BackgroundWrite = nil, nil, nil, nil
		}
	}
}

func reconcileRecoveries(s *model.ClusterSnapshot, targets map[string]model.Target, chains map[string]model.Chain) {
	counts := map[string]int{}
	for _, task := range s.Recoveries {
		counts[task.ID]++
	}
	valid := s.Recoveries[:0]
	for _, task := range s.Recoveries {
		src, srcOK := targets[task.SourceTargetID]
		dst, dstOK := targets[task.DestinationTargetID]
		if !srcOK || !dstOK || counts[task.ID] != 1 {
			conflict(s, "snapshot-builder", task.ID, "recoveryIdentity")
			continue
		}
		if e := task.Evidence; e != nil && !e.Matches(chains[e.ChainID], src, dst) {
			conflict(s, e.Source, task.ID, "recoveryEndpoints")
		}
		valid = append(valid, task)
	}
	s.Recoveries = valid
	for _, id := range model.UnmeasuredSyncs(s.Targets, s.Recoveries) {
		s.MissingData = append(s.MissingData, model.MissingData{Source: "snapshot-builder", Resource: id, Field: "recoveryProgress", Reason: "syncing target has no measured recovery stream"})
	}
}
