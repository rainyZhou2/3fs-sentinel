package factory

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/admin"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/aiworkload"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/clickhouse"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/foundationdb"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/hardware"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type Factory struct {
	Client    client.Reader
	FDBBinary string
}

func (f Factory) Providers(ctx context.Context, cluster *v1alpha1.StorageCluster) ([]provider.Provider, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if cluster.Spec.FoundationDBSecretRef != nil {
		if err := foundationdb.CheckBinary(f.FDBBinary); err != nil {
			return nil, nil, err
		}
	}
	temp, err := os.MkdirTemp("", "3fsrf-credentials-*")
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() { _ = os.RemoveAll(temp) }
	if err := os.Chmod(temp, 0700); err != nil {
		cleanup()
		return nil, nil, err
	}
	adminProvider := admin.Provider{ClusterID: cluster.Spec.ClusterID}
	for i, endpoint := range cluster.Spec.Gateways {
		ca, err := f.secret(ctx, cluster.Namespace, endpoint.CASecretRef, "ca.crt")
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		certificate, key, err := f.clientCertificate(ctx, cluster.Namespace, endpoint.ClientCertificateSecretRef)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		prefix := filepath.Join(temp, fmt.Sprintf("gateway-%d", i))
		if err := os.Mkdir(prefix, 0700); err != nil {
			cleanup()
			return nil, nil, err
		}
		caFile, certFile, keyFile := filepath.Join(prefix, "ca.crt"), filepath.Join(prefix, "tls.crt"), filepath.Join(prefix, "tls.key")
		for path, data := range map[string][]byte{caFile: ca, certFile: certificate, keyFile: key} {
			if err := os.WriteFile(path, data, 0600); err != nil {
				cleanup()
				return nil, nil, err
			}
		}
		adminProvider.Endpoints = append(adminProvider.Endpoints, admin.Endpoint{Address: endpoint.Endpoint, CAFile: caFile, CertFile: certFile, KeyFile: keyFile, ServerName: endpoint.ServerName})
	}
	providers := []provider.Provider{adminProvider}
	if cluster.Spec.ClickHouse != nil {
		dsn, err := f.secret(ctx, cluster.Namespace, cluster.Spec.ClickHouse.DSNSecretRef, "dsn")
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		configMap, err := f.configMap(ctx, cluster.Namespace, cluster.Spec.ClickHouse.ConfigMapRef.Name)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		config, err := clickhouse.LoadConfigWithShards(ctx, []byte(configMap.Data["config.json"]), string(dsn), func(ctx context.Context, name string) ([]byte, error) {
			if len(validation.IsDNS1123Subdomain(name)) != 0 {
				return nil, fmt.Errorf("invalid tag shard ConfigMap name")
			}
			part, err := f.configMap(ctx, cluster.Namespace, name)
			if err != nil {
				return nil, err
			}
			return []byte(part.Data["tags.json"]), nil
		})
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		providers = append(providers, clickhouse.Provider{Config: config})
	}
	if cluster.Spec.TopologyConfigMapRef != nil {
		configMap, err := f.configMap(ctx, cluster.Namespace, cluster.Spec.TopologyConfigMapRef.Name)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		provider, err := hardware.Parse([]byte(configMap.Data["topology.json"]))
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		providers = append(providers, provider)
	}
	if cluster.Spec.AIWorkloadConfigMapRef != nil {
		configMap, err := f.configMap(ctx, cluster.Namespace, cluster.Spec.AIWorkloadConfigMapRef.Name)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		provider, err := aiworkload.Parse([]byte(configMap.Data["workloads.json"]))
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		providers = append(providers, provider)
	}
	if ref := cluster.Spec.FoundationDBSecretRef; ref != nil {
		data, err := f.secret(ctx, cluster.Namespace, corev1.SecretReference{Name: ref.Name}, "fdb.cluster")
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		if len(data) > 1<<20 || len(bytes.TrimSpace(data)) == 0 || bytes.IndexByte(data, 0) >= 0 {
			cleanup()
			return nil, nil, fmt.Errorf("invalid fdb.cluster Secret data")
		}
		path := filepath.Join(temp, "fdb.cluster")
		if err := os.WriteFile(path, data, 0600); err != nil {
			cleanup()
			return nil, nil, err
		}
		providers = append(providers, foundationdb.Provider{Binary: f.FDBBinary, ClusterFile: path})
	}
	if ref := cluster.Spec.TelemetrySecretRef; ref != nil {
		var secret corev1.Secret
		if err := f.Client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: ref.Name}, &secret); err != nil {
			cleanup()
			return nil, nil, err
		}
		p, err := telemetry.New(strings.TrimSpace(string(secret.Data["endpoint"])), secret.Data["ca.crt"], secret.Data["tls.crt"], secret.Data["tls.key"])
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		providers = append(providers, p)
	}
	return providers, cleanup, nil
}
func (f Factory) secret(ctx context.Context, namespace string, ref corev1.SecretReference, key string) ([]byte, error) {
	if ref.Namespace != "" && ref.Namespace != namespace {
		return nil, fmt.Errorf("cross-namespace credential reference denied")
	}
	var secret corev1.Secret
	if err := f.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, &secret); err != nil {
		return nil, err
	}
	value, ok := secret.Data[key]
	if !ok || len(value) == 0 {
		return nil, fmt.Errorf("secret %q key %q is empty", ref.Name, key)
	}
	return append([]byte(nil), value...), nil
}
func (f Factory) clientCertificate(ctx context.Context, namespace string, ref corev1.SecretReference) ([]byte, []byte, error) {
	if ref.Namespace != "" && ref.Namespace != namespace {
		return nil, nil, fmt.Errorf("cross-namespace credential reference denied")
	}
	var secret corev1.Secret
	if err := f.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, &secret); err != nil {
		return nil, nil, err
	}
	cert, key := secret.Data["tls.crt"], secret.Data["tls.key"]
	if len(cert) == 0 || len(key) == 0 {
		return nil, nil, fmt.Errorf("incomplete gateway client credentials")
	}
	return cert, key, nil
}
func (f Factory) configMap(ctx context.Context, namespace, name string) (*corev1.ConfigMap, error) {
	var value corev1.ConfigMap
	if err := f.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &value); err != nil {
		return nil, err
	}
	return &value, nil
}
