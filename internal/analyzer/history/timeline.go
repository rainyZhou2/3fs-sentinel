package history

import (
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"sort"
	"time"
)

type Event struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Before string `json:"before,omitempty"`
	After  string `json:"after,omitempty"`
}
type Frame struct {
	Hash        string                  `json:"snapshotHash"`
	ObservedAt  time.Time               `json:"observedAt"`
	Complete    bool                    `json:"complete"`
	Changed     []Event                 `json:"changed"`
	New         []string                `json:"new"`
	Persisting  []string                `json:"persisting"`
	Resolved    []string                `json:"resolved"`
	Unconfirmed []string                `json:"unconfirmed"`
	Workloads   []model.WorkloadFinding `json:"workloads"`
}
type key struct{ kind, id string }
type Timeline struct {
	cluster string
	at      time.Time
	state   map[key]string
	risks   map[string]bool
}

func (t *Timeline) Observe(s *model.ClusterSnapshot, hash string, a model.AnalysisResult) (Frame, error) {
	if s == nil || s.ClusterID == "" || t.cluster != "" && t.cluster != s.ClusterID || !s.ObservedAt.After(t.at) {
		return Frame{}, fmt.Errorf("timeline requires observations of one cluster in strictly increasing order")
	}
	f := Frame{Hash: hash, ObservedAt: s.ObservedAt, Complete: s.Quality.Complete && !s.ConfigChangedDuringCapture && !s.Stale(s.CreatedAt) && len(s.MissingData) == 0, Workloads: a.Workload}
	state := map[key]string{}
	for _, chain := range s.Chains {
		state[key{"chainVersion", chain.ID}] = chain.Version
	}
	for _, target := range s.Targets {
		state[key{"target", target.ID}] = string(target.State)
	}
	for _, path := range s.Paths {
		state[key{"path", path.Path}] = path.State
	}
	for _, task := range s.Recoveries {
		remaining := "Unknown"
		if task.PendingSyncBytes != nil {
			remaining = fmt.Sprint(*task.PendingSyncBytes)
		}
		state[key{"remainingBytes", task.ID}] = remaining
	}
	if t.state != nil {
		for k, v := range state {
			if t.state[k] != v {
				f.Changed = append(f.Changed, Event{k.kind, k.id, t.state[k], v})
			}
		}
		for k, v := range t.state {
			if _, found := state[k]; !found {
				if f.Complete {
					f.Changed = append(f.Changed, Event{k.kind, k.id, v, ""})
				} else {
					state[k] = v
				}
			}
		}
	}
	next := map[string]bool{}
	for _, finding := range a.Findings {
		if t.risks[finding.ID] {
			f.Persisting = append(f.Persisting, finding.ID)
		} else {
			f.New = append(f.New, finding.ID)
		}
		next[finding.ID] = true
	}
	for id := range t.risks {
		if !next[id] {
			if f.Complete {
				f.Resolved = append(f.Resolved, id)
			} else {
				f.Unconfirmed = append(f.Unconfirmed, id)
				next[id] = true
			}
		}
	}
	sort.Slice(f.Changed, func(i, j int) bool {
		a, b := f.Changed[i], f.Changed[j]
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.ID < b.ID
	})
	sort.Strings(f.New)
	sort.Strings(f.Resolved)
	sort.Strings(f.Persisting)
	sort.Strings(f.Unconfirmed)
	t.at, t.cluster, t.state, t.risks = s.ObservedAt, s.ClusterID, state, next
	return f, nil
}
