package model

import (
	"encoding/json"
	"testing"
	"time"
)

func TestPolicyDurationsAffectHashAndRoundTrip(t *testing.T) {
	p := DefaultPolicy("storage")
	p.BaselineWindow += 3 * time.Nanosecond
	p.Guardrails.SnapshotMaxAge += time.Nanosecond
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var got Policy
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.BaselineWindow != p.BaselineWindow || got.Guardrails.SnapshotMaxAge != p.Guardrails.SnapshotMaxAge {
		t.Error("durations lost during JSON round-trip")
	}
	want, err := CanonicalHash(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"baseline", "age"} {
		alt := p
		if field == "baseline" {
			alt.BaselineWindow++
		} else {
			alt.Guardrails.SnapshotMaxAge++
		}
		hash, err := CanonicalHash(alt)
		if err != nil || hash == want {
			t.Errorf("hash ignored %s: %v", field, err)
		}
	}
}

func TestCloneDoesNotShareNestedPointers(t *testing.T) {
	value := 12.0
	s := ClusterSnapshot{Recoveries: []RecoveryTask{{NetworkProductionBPS: &value}}, Workloads: []WorkloadRecord{{ObservedP99MS: &value}}, Nodes: []ServiceNode{{Targets: []string{"first"}}}}
	copy := s.Clone()
	*copy.Recoveries[0].NetworkProductionBPS = 4
	*copy.Workloads[0].ObservedP99MS = 3
	copy.Nodes[0].Targets[0] = "second"
	if value != 12 || s.Nodes[0].Targets[0] != "first" {
		t.Error("mutation escaped cloned snapshot")
	}
}
