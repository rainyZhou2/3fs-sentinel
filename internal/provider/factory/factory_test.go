package factory

import (
	"context"
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"testing"
)

func TestDataBoundary(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := core.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&core.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "other", Name: "ca"}, Data: map[string][]byte{"ca.crt": []byte("test")}}).Build()
	f := Factory{Client: c}
	if _, err := f.secret(context.Background(), "home", core.SecretReference{Name: "ca", Namespace: "other"}, "ca.crt"); err == nil {
		t.Error("cross-namespace Secret read")
	}
	cl := &v1.StorageCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "home"}}
	cl.Spec.ClusterID = "storage"
	cl.Spec.FoundationDBSecretRef = &core.LocalObjectReference{Name: "fdb"}
	if _, cleanup, err := f.Providers(t.Context(), cl); err == nil {
		cleanup()
		t.Fatal("unconfigured fdbcli accepted")
	}
}
