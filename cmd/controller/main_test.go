package main

import (
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"os"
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
