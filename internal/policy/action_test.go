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
