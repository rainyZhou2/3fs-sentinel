package factory

import (
	"crypto/sha256"
	"fmt"
	"testing"

	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/clickhouse"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestClickHouseShards(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := core.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"valid", "missing", "cross-namespace", "corrupt", "duplicate", "invalid-name"} {
		t.Run(mode, func(t *testing.T) {
			meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Name: name, Namespace: "lab"} }
			a := `{"a":{"targetId":"1","chainId":"10"}}`
			b := `{"b":{"targetId":"1","chainId":"20"}}`
			if mode == "duplicate" {
				b = a
			}
			name := "part-b"
			if mode == "invalid-name" {
				name = "other/part-b"
			}
			root := fmt.Sprintf(`{"readMetric":"r","writeMetric":"w","maxTotalRows":24000000,"tagShards":[{"name":"part-a","sha256":"%x"},{"name":"%s","sha256":"%x"}]}`, sha256.Sum256([]byte(a)), name, sha256.Sum256([]byte(b)))
			if mode == "corrupt" {
				b += " "
			}
			partB := &core.ConfigMap{ObjectMeta: meta(name), Data: map[string]string{"tags.json": b}}
			if mode == "cross-namespace" {
				partB.Namespace = "other"
			}
			if mode == "missing" {
				partB.Name = "unreferenced"
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
				&core.Secret{ObjectMeta: meta("ch"), Data: map[string][]byte{"dsn": []byte("test")}},
				&core.ConfigMap{ObjectMeta: meta("root"), Data: map[string]string{"config.json": root}},
				&core.ConfigMap{ObjectMeta: meta("part-a"), Data: map[string]string{"tags.json": a}}, partB).Build()
			cl := &v1.StorageCluster{ObjectMeta: meta("cluster")}
			cl.Spec.ClickHouse = &v1.ClickHouseSpec{DSNSecretRef: core.SecretReference{Name: "ch"}, ConfigMapRef: core.LocalObjectReference{Name: "root"}}
			ps, cleanup, err := (Factory{Client: c}).Providers(t.Context(), cl)
			if err != nil {
				if mode == "valid" {
					t.Fatal(err)
				}
				return
			}
			defer cleanup()
			if mode != "valid" {
				t.Fatal("unsafe shard configuration accepted")
			}
			p := ps[1].(clickhouse.Provider)
			if len(p.Config.TargetAliases) != 2 || p.Config.TagChains["b"] != "20" || p.Config.TargetAliases["a"] != "1" {
				t.Fatal("lost mapping")
			}
		})
	}
}
