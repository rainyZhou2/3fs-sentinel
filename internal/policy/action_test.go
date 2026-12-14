package policy

import (
	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	corev1 "k8s.io/api/core/v1"
	"testing"
)

func TestPlanAction(t *testing.T) {
	inline := v1alpha1.PlanAction{Type: "SimulateNodeMaintenance", NodeID: "17"}
	action, err := PlanAction(inline, nil)
	if err != nil || action.Type != model.EvaluateMaintenance || action.ResourceID != "17" {
		t.Fatalf("%+v %v", action, err)
	}
	inline.RackID = "bad"
	if _, err := PlanAction(inline, nil); err == nil {
		t.Fatal("ambiguous identifiers")
	}
	ref := v1alpha1.PlanAction{Type: "FailNode", ActionConfigMapRef: &corev1.LocalObjectReference{Name: "inputs"}}
	valid := `{"type":"FailNode","resourceId":"17"}`
	for _, s := range []string{"", valid + valid, `{"type":"FailNode","resourceId":"1","resourceId":"2"}`, `{"type":"FailNode","resourceId":"17","extra":1}`, `{"type":"FailRack","resourceId":"17"}`, `{"type":"FailNode"}`} {
		if _, err := PlanAction(ref, []byte(s)); err == nil {
			t.Errorf("accepted %s", s)
		}
	}
	if a, err := PlanAction(ref, []byte(valid)); err != nil || a.ResourceID != "17" {
		t.Fatalf("%v %v", a, err)
	}
	ref.NodeID = "17"
	if _, err := PlanAction(ref, []byte(valid)); err == nil {
		t.Fatal("accepted inline and referenced action")
	}
}

func TestBoundedBatchAction(t *testing.T) {
	valid := v1alpha1.PlanAction{Type: "EvaluateMaintenanceBatch", NodeIDs: []string{"a", "b"}, SecondaryNodeID: "c"}
	if _, err := PlanAction(valid, nil); err != nil {
		t.Fatal(err)
	}
	for _, nodes := range [][]string{{}, {"a", "a"}, {"a", "c"}, {"b", "a"}, {" "}, make([]string, 65)} {
		invalid := valid
		invalid.NodeIDs = nodes
		if _, err := PlanAction(invalid, nil); err == nil {
			t.Fatal("invalid batch accepted", nodes)
		}
	}
	invalid := valid
	invalid.NodeID = "other"
	if _, err := PlanAction(invalid, nil); err == nil {
		t.Fatal("multiple action scopes")
	}
	invalid.Type = "FailNode"
	if _, err := PlanAction(invalid, nil); err == nil {
		t.Fatal("batch fields in single action")
	}
}
