package main

import (
	"encoding/json"
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"os"
	"strings"
	"testing"
)

func TestRuntimeTypes(t *testing.T) {
	s, err := controllerScheme()
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range []runtime.Object{&core.Secret{}, &core.ConfigMap{}, &v1.StorageCluster{}, &v1.StorageMaintenancePlan{}, &v1.StorageReliabilityPolicy{}} {
		if _, _, err := s.ObjectKinds(o); err != nil {
			t.Fatal(err)
		}
	}
}
func TestEmptyCredential(t *testing.T) {
	path := t.TempDir() + "/token"
	if err := os.WriteFile(path, []byte("  "), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readCredential(path, true); err == nil {
		t.Fatal("blank token accepted")
	}
}

func TestPlanDecisionJSON(t *testing.T) {
	for _, tc := range []struct {
		phase string
		ok    bool
		want  string
	}{{"Simulated", false, "false"}, {"Approved", true, "true"}, {"Pending", false, ""}} {
		raw, err := json.Marshal(planStatus(&v1.StorageMaintenancePlan{Status: v1.StorageMaintenancePlanStatus{Phase: tc.phase, FeasibleByModel: tc.ok}}, "east"))
		if err != nil || strings.Contains(string(raw), "feasibleByModel") != (tc.want != "") || tc.want != "" && !strings.Contains(string(raw), `"feasibleByModel":`+tc.want) {
			t.Fatalf("%s: %s %v", tc.phase, raw, err)
		}
	}
}
