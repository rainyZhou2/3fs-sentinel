package factory

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/foundationdb"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestOptionalFoundationDBPreflight(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := core.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	meta := metav1.ObjectMeta{Namespace: "lab", Name: "connection"}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&core.Secret{ObjectMeta: meta, Data: map[string][]byte{"fdb.cluster": []byte("opaque-fixture")}}).Build()
	f := Factory{Client: c, FDBBinary: filepath.Join(t.TempDir(), "fdbcli")}
	cluster := &v1.StorageCluster{ObjectMeta: meta}
	cluster.Spec.ClusterID = "lab"
	without, cleanup, err := f.Providers(t.Context(), cluster)
	if err != nil {
		t.Fatal(err)
	}
	cleanup()
	if len(without) != 1 {
		t.Fatal("optional provider enabled implicitly")
	}
	cluster.Spec.FoundationDBSecretRef = &core.LocalObjectReference{Name: "not-present"}
	if _, _, err := f.Providers(t.Context(), cluster); err == nil || !strings.Contains(err.Error(), "fdbcli") {
		t.Fatal("missing binary was not rejected before Secret access", err)
	}
	cluster.Spec.FoundationDBSecretRef.Name = meta.Name
	if err := os.WriteFile(f.FDBBinary, []byte("#!/bin/sh\nexit 1\n"), 0500); err != nil {
		t.Fatal(err)
	}
	ps, cleanup, err := f.Providers(t.Context(), cluster)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	p := ps[1].(foundationdb.Provider)
	info, err := os.Lstat(p.ClusterFile)
	if err != nil || info.Mode().Perm() != 0600 || p.Binary != f.FDBBinary {
		t.Fatal(info, err)
	}
	cleanup()
	if _, err := os.Lstat(p.ClusterFile); !os.IsNotExist(err) {
		t.Fatal("temporary credential retained", err)
	}
}
