package history_test

import (
	"slices"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/history"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestRecoveryDisappearanceRequiresCompleteEvidence(t *testing.T) {
	var timeline history.Timeline
	at := time.Unix(1700000000, 0)
	remaining := uint64(53)
	snapshot := &model.ClusterSnapshot{ClusterID: "lab", ObservedAt: at, CreatedAt: at,
		Quality:    model.DataQuality{Complete: true, StaleAfter: at.Add(time.Hour)},
		Recoveries: []model.RecoveryTask{{ID: "job", PendingSyncBytes: &remaining}, {ID: "pending"}},
		Paths:      []model.PathHealth{{Path: "DataPath", State: "Healthy"}, {Path: "MetadataPath", State: "Healthy"}}}
	risks := model.AnalysisResult{Findings: []model.Finding{{ID: "job"}, {ID: "pending"}}}
	first, err := timeline.Observe(snapshot, "first", risks)
	if err != nil || !slices.Equal(first.New, []string{"job", "pending"}) {
		t.Fatal(first, err)
	}
	snapshot.ObservedAt = at.Add(time.Second)
	snapshot.CreatedAt = snapshot.ObservedAt
	snapshot.Quality.Complete = false
	snapshot.Recoveries = nil
	snapshot.Paths[0].State = "Degraded"
	snapshot.Paths[1].State = "Unknown"
	partial, err := timeline.Observe(snapshot, "second", model.AnalysisResult{Findings: risks.Findings[:1]})
	if err != nil || !slices.Equal(partial.Unconfirmed, []string{"pending"}) || !slices.Equal(partial.Persisting, []string{"job"}) || len(partial.Resolved) != 0 || len(partial.Changed) != 2 || partial.Changed[0].ID != "DataPath" {
		t.Fatal(partial, err)
	}
	snapshot.ObservedAt = at.Add(2 * time.Second)
	snapshot.CreatedAt = snapshot.ObservedAt
	snapshot.Quality.Complete = true
	snapshot.Paths[0].State = "Healthy"
	last, err := timeline.Observe(snapshot, "last", model.AnalysisResult{})
	if err != nil || !slices.Equal(last.Resolved, []string{"job", "pending"}) || len(last.Changed) != 3 || last.Changed[1].Kind != "remainingBytes" || last.Changed[1].Before != "53" || last.Changed[2].Before != "Unknown" {
		t.Fatal(last, err)
	}
}
