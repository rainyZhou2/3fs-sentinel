package telemetry

import (
	"fmt"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Progress struct {
	ID           string   `json:"id"`
	ChainID      string   `json:"chainId"`
	ChainVersion string   `json:"chainVersion"`
	Source       string   `json:"sourceTargetId"`
	Destination  string   `json:"destinationTargetId"`
	Path         string   `json:"networkPathId"`
	Total        *uint64  `json:"totalBytes,omitempty"`
	Completed    *uint64  `json:"completedBytes,omitempty"`
	Limit        *float64 `json:"policyLimitBps,omitempty"`
}

type PathBudget struct {
	ID         string    `json:"id"`
	Targets    []string  `json:"targetIds"`
	Start      time.Time `json:"windowStart"`
	End        time.Time `json:"windowEnd"`
	Production *float64  `json:"productionBps,omitempty"`
	Capacity   *float64  `json:"safeCapacityBps,omitempty"`
}

func validID(id string) bool {
	return id != "" && len(id) <= 128 && strings.TrimSpace(id) == id && !strings.ContainsAny(id, "\x00\n\r")
}

func (v Report) discover(f *model.Fragment) error {
	if len(v.Progress)+len(v.Tasks) > 1024 || len(v.Budgets) > 1024 || len(v.Progress) != 0 && len(v.Tasks) != 0 {
		return fmt.Errorf("ambiguous or excessive recovery observations")
	}
	paths := map[string]PathBudget{}
	members := map[string]map[string]bool{}
	for _, p := range v.Budgets {
		if !validID(p.ID) || members[p.ID] != nil || len(p.Targets) < 2 || len(p.Targets) > 4096 || p.Start.IsZero() || !p.End.After(p.Start) || p.End.After(v.Observed) || p.Production != nil && *p.Production < 0 || p.Capacity != nil && *p.Capacity < 0 {
			return fmt.Errorf("invalid recovery path")
		}
		paths[p.ID] = p
		members[p.ID] = map[string]bool{}
		for _, id := range p.Targets {
			if !validID(id) || members[p.ID][id] {
				return fmt.Errorf("invalid recovery path endpoint")
			}
			members[p.ID][id] = true
		}
	}
	for _, task := range v.Tasks {
		if task.Evidence != nil {
			return fmt.Errorf("progress evidence must be collected from recoveryProgress")
		}
	}
	for _, r := range v.Progress {
		if _, err := model.CanonicalVersion(r.ChainVersion); err != nil || !validID(r.ID) || !validID(r.ChainID) || !validID(r.Source) || !validID(r.Destination) || !validID(r.Path) || r.Total != nil && r.Completed != nil && *r.Completed > *r.Total {
			return fmt.Errorf("invalid recovery progress")
		}
		evidence := &model.RecoveryEvidence{Source: model.ProgressSource, ChainID: r.ChainID, ChainVersion: r.ChainVersion, ObservedAt: v.Observed, TotalBytes: r.Total, CompletedBytes: r.Completed}
		task := model.RecoveryTask{ID: r.ID, SourceTargetID: r.Source, DestinationTargetID: r.Destination, NetworkPathID: r.Path, PendingSyncBytes: evidence.Remaining(), PolicyLimitBPS: r.Limit, Evidence: evidence}
		if p, ok := paths[r.Path]; ok {
			if !members[r.Path][r.Source] || !members[r.Path][r.Destination] {
				return fmt.Errorf("recovery endpoints not on measured path")
			}
			evidence.WindowStart, evidence.WindowEnd = p.Start, p.End
			if p.End.Before(f.ObservedAt) {
				f.ObservedAt = p.End
			}
			task.NetworkProductionBPS = p.Production
			if p.Capacity != nil {
				task.NetworkCapacityBPS = model.Estimate{Known: true, Lower: *p.Capacity, Upper: *p.Capacity, Unit: "B/s", Method: "measured safe path capacity", Confidence: "MetricEstimated"}
			}
		}
		if task.PendingSyncBytes == nil || task.NetworkProductionBPS == nil || !task.NetworkCapacityBPS.Known {
			f.Complete = false
			f.Missing = append(f.Missing, model.MissingData{Source: f.Source, Resource: r.ID, Field: "recoveryProgress", Reason: "missing byte counters or measured path budget"})
		}
		f.Recoveries = append(f.Recoveries, task)
	}
	return model.ValidateRecoveryTasks(f.Recoveries)
}
