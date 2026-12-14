package calibration

import (
	"cmp"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Independence struct {
	RawTrials         int `json:"rawTrials"`
	IndependentTrials int `json:"independentTrials"`
	ExcludedTrials    int `json:"excludedTrials"`
	RawTasks          int `json:"rawRecoveryTasks"`
	IndependentTasks  int `json:"independentRecoveryTasks"`
	ExcludedTasks     int `json:"excludedRecoveryTasks"`
}

type Exclusion struct {
	ConflictsWith string   `json:"conflictsWith,omitempty"`
	Reasons       []string `json:"reasons"`
}

type recoverySample struct {
	source, destination, chain, version string
	sampled, completed                  time.Time
}

type observations struct {
	targets              map[string]bool
	start, end, rejoined time.Time
	progress             map[recoverySample]bool
}

// BindObservations retains the measured identities only. Neither package
// timestamps nor caller-assigned task labels identify an independent sample.
func (t *Trial) BindObservations(failed []string, fault, rejoined *graph.Graph, tasks []model.RecoveryTask, completed map[string]time.Time) {
	t.sample = nil
	if len(failed) == 0 || len(tasks) == 0 || len(completed) != len(tasks) {
		return
	}
	s := &observations{targets: make(map[string]bool, len(failed)), progress: make(map[recoverySample]bool, len(tasks))}
	for _, id := range failed {
		target, ok := rejoined.Target(id)
		if !ok || target.Quality.ObservedAt.IsZero() {
			return
		}
		if target.Quality.ObservedAt.After(s.rejoined) {
			s.rejoined = target.Quality.ObservedAt
		}
		s.targets[id] = true
	}
	// checkCoverage requires every surviving position to have this same window.
	for _, target := range fault.Snapshot().Targets {
		if target.State == model.Serving {
			row, ok := fault.MetricsForTarget(target.ID)
			if !ok {
				return
			}
			s.start, s.end = row.WindowStart, row.WindowEnd
			break
		}
	}
	if s.start.Before(t.EventAt) || !s.end.After(s.start) || !s.rejoined.After(s.end) {
		return
	}
	for _, task := range tasks {
		e := task.Evidence
		end := completed[task.ID]
		if e == nil || !end.After(e.ObservedAt) || !s.rejoined.After(end) {
			return
		}
		key := recoverySample{task.SourceTargetID, task.DestinationTargetID, e.ChainID, e.ChainVersion, e.ObservedAt.UTC(), end.UTC()}
		if s.progress[key] {
			return
		}
		s.progress[key] = true
	}
	t.sample = s
}

func (t Trial) SnapshotHashes() [4]string {
	ids := [4]string{t.BaselineHash, t.ObservedHash, t.RejoinedHash}
	if t.Recovery != nil {
		ids[3] = t.Recovery.Hash
	}
	return ids
}

func overlaps[K comparable](left, right map[K]bool) bool {
	if len(left) > len(right) {
		left, right = right, left
	}
	for key := range left {
		if right[key] {
			return true
		}
	}
	return false
}

func conflict(earlier, later Trial) []string {
	var reasons []string
	previous := earlier.SnapshotHashes()
	for _, digest := range later.SnapshotHashes() {
		if digest != "" && slices.Contains(previous[:], digest) {
			reasons = append(reasons, "ReusedSnapshot")
			break
		}
	}
	a, b := earlier.sample, later.sample
	if later.EventAt.After(a.rejoined) {
		return reasons
	}
	if overlaps(a.progress, b.progress) {
		reasons = append(reasons, "ReusedRecoveryObservation")
	}
	if overlaps(a.targets, b.targets) {
		if a.start.Before(b.end) && b.start.Before(a.end) {
			reasons = append(reasons, "OverlappingCounterWindows")
		}
		reasons = append(reasons, "OverlappingFaultEvents")
	}
	return reasons
}

// The CLI has already enforced a single cluster and policy. Never partition
// before this check: changing a workload or resource alias cannot confer independence.
func independentTrials(trials []Trial) ([]Trial, *Independence) {
	stats := &Independence{RawTrials: len(trials)}
	order := make([]int, len(trials))
	for i := range trials {
		order[i] = i
	}
	slices.SortFunc(order, func(i, j int) int {
		if c := trials[i].EventAt.Compare(trials[j].EventAt); c != 0 {
			return c
		}
		return cmp.Compare(trials[i].ID, trials[j].ID)
	})
	selected := make([]Trial, 0, len(trials))
	for _, i := range order {
		t := &trials[i]
		if t.Recovery != nil {
			stats.RawTasks += t.Recovery.Tasks
		}
		if t.sample == nil {
			t.Exclusion = &Exclusion{Reasons: []string{"MissingIndependenceEvidence"}}
			continue
		}
		for _, prior := range selected {
			if reasons := conflict(prior, *t); len(reasons) > 0 {
				t.Exclusion = &Exclusion{ConflictsWith: prior.ID, Reasons: reasons}
				break
			}
		}
		if t.Exclusion == nil {
			selected = append(selected, *t)
			if t.Recovery != nil {
				stats.IndependentTasks += t.Recovery.Tasks
			}
		}
	}
	stats.IndependentTrials = len(selected)
	stats.ExcludedTrials = stats.RawTrials - stats.IndependentTrials
	stats.ExcludedTasks = stats.RawTasks - stats.IndependentTasks
	return selected, stats
}
