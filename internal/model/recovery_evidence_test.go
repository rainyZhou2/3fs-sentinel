package model

import (
	"testing"
	"time"
)

func TestProgressOwnership(t *testing.T) {
	total, done := uint64(10), uint64(4)
	e := &RecoveryEvidence{Source: ProgressSource, ChainID: "c", ChainVersion: "1", TotalBytes: &total, CompletedBytes: &done, ObservedAt: time.Unix(1800000000, 0)}
	task := RecoveryTask{ID: "job", SourceTargetID: "a", DestinationTargetID: "b", NetworkPathID: "p", Evidence: e, PendingSyncBytes: e.Remaining()}
	if err := ValidateRecoveryTasks([]RecoveryTask{task}); err != nil {
		t.Fatal(err)
	}
	if (Action{Type: AddRecoveryLoad, RecoveryTasks: []RecoveryTask{task}}).Validate() == nil {
		t.Error("action accepted measured evidence")
	}
	original := ClusterSnapshot{Recoveries: []RecoveryTask{task}}
	copy := original.Clone()
	*copy.Recoveries[0].Evidence.CompletedBytes = 1
	if *original.Recoveries[0].Evidence.CompletedBytes != 4 || ValidateRecoveryTasks(copy.Recoveries) == nil {
		t.Error("unverified or mutable counters")
	}
}
