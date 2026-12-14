//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	v1 "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/command"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/clientcmd"
	api "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"
)

type fixtureRunner struct{}

func (fixtureRunner) Run(ctx context.Context, name, table, version string, out io.Writer) (command.Result, error) {
	if table != "" {
		name = "by-table"
	}
	data, err := os.ReadFile(filepath.Join("../../internal/provider/admin/testdata", name+".txt"))
	if err != nil {
		return command.Result{}, err
	}
	now := time.Now().UTC()
	out.(interface{ SetCommandMetadata(string, time.Time) }).SetCommandMetadata(name, now)
	_, err = out.Write(data)
	return command.Result{CommandID: name, StartedAt: now}, err
}
func checked(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func loopback(t *testing.T) net.Listener {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	checked(t, err)
	return l
}
func certificates(t *testing.T, dir string) map[string][]byte {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	checked(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "unit"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	checked(t, err)
	priv, err := x509.MarshalPKCS8PrivateKey(key)
	checked(t, err)
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	files := map[string][]byte{"ca.crt": cert, "tls.crt": cert, "tls.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: priv})}
	for name, data := range files {
		checked(t, os.WriteFile(filepath.Join(dir, name), data, 0600))
	}
	return files
}
func gateway(t *testing.T, dir string) (string, map[string][]byte) {
	files := certificates(t, dir)
	src, err := server.NewCertificateSource(server.TLSFiles{CertFile: dir + "/tls.crt", KeyFile: dir + "/tls.key", ClientCAFile: dir + "/ca.crt"})
	checked(t, err)
	l := loopback(t)
	g := grpc.NewServer(grpc.Creds(credentials.NewTLS(src.Config())))
	gatewayv1.RegisterAdminGatewayServer(g, server.New(server.Config{Certificates: src, ClusterID: "lab", Release: "e23f2af", PerClientRate: 100, AllowedClients: map[string]bool{"unit": true}}, fixtureRunner{}, slog.New(slog.NewTextHandler(io.Discard, nil))))
	go func() {
		if err := g.Serve(l); err != nil && err != grpc.ErrServerStopped {
			t.Errorf("gateway: %v", err)
		}
	}()
	t.Cleanup(g.Stop)
	return l.Addr().String(), files
}
func TestLeaderFailover(t *testing.T) {
	dir := t.TempDir()
	env := envtest.Environment{UseExistingCluster: new(bool), CRDDirectoryPaths: []string{"../../config/crd/bases"}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	checked(t, err)
	t.Cleanup(func() { checked(t, env.Stop()) })
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	scheme := runtime.NewScheme()
	checked(t, v1.AddToScheme(scheme))
	checked(t, core.AddToScheme(scheme))
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	checked(t, err)
	endpoint, files := gateway(t, dir)
	meta := metav1.ObjectMeta{Name: "lab", Namespace: "default"}
	checked(t, c.Create(ctx, &core.Secret{ObjectMeta: meta, Data: files}))
	ref := core.SecretReference{Name: "lab"}
	cluster := &v1.StorageCluster{ObjectMeta: meta, Spec: v1.StorageClusterSpec{ClusterID: "lab", Gateways: []v1.GatewayEndpoint{{Name: "lab", Endpoint: endpoint, ServerName: "localhost", CASecretRef: ref, ClientCertificateSecretRef: ref}}, Observation: v1.ObservationSpec{Interval: metav1.Duration{Duration: 10 * time.Second}, MaxSnapshotAge: metav1.Duration{Duration: time.Minute}}}}
	raw, err := os.ReadFile("../lab/policy.yaml")
	checked(t, err)
	var policy v1.StorageReliabilityPolicy
	checked(t, yaml.UnmarshalStrict(raw, &policy))
	policy.Namespace = meta.Namespace
	checked(t, c.Create(ctx, &policy))
	cluster.Spec.Observation.PolicyRef = policy.Name
	checked(t, c.Create(ctx, cluster))
	kube := api.Config{Clusters: map[string]*api.Cluster{"test": {Server: cfg.Host, CertificateAuthorityData: cfg.CAData}}, AuthInfos: map[string]*api.AuthInfo{"test": {ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData}}, Contexts: map[string]*api.Context{"test": {Cluster: "test", AuthInfo: "test"}}, CurrentContext: "test"}
	checked(t, clientcmd.WriteToFile(kube, dir+"/config"))
	key := make([]byte, 32)
	_, err = rand.Read(key)
	checked(t, err)
	token := hex.EncodeToString(key)
	checked(t, os.WriteFile(dir+"/token", []byte(token), 0600))
	build := exec.CommandContext(ctx, "go", "build", "-o", dir+"/controller", "../../cmd/controller")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %s %v", out, err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(files["ca.crt"])
	h := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}}
	defer h.CloseIdleConnections()
	addresses := make([]string, 2)
	replicas := make([]*exec.Cmd, 2)
	for i := range replicas {
		l := loopback(t)
		addr := l.Addr().String()
		checked(t, l.Close())
		addresses[i] = "https://" + addr
		cmd := exec.CommandContext(ctx, dir+"/controller", "--namespace=default", "--api-token-file="+dir+"/token", "--http-address="+addr, "--artifact-root="+dir+"/store", "--http-tls-key="+dir+"/tls.key", "--http-tls-cert="+dir+"/tls.crt", "--enable-export")
		cmd.Env = []string{"KUBECONFIG=" + dir + "/config", "HOME=" + dir, "TMPDIR=" + dir}
		var logs bytes.Buffer
		cmd.Stderr = &logs
		checked(t, cmd.Start())
		replicas[i] = cmd
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
			if t.Failed() {
				t.Log(logs.String())
			}
		})
	}
	read := func(i int, path string) (bool, string) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, addresses[i]+path, nil)
		checked(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := h.Do(req)
		if err != nil {
			return false, ""
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil || resp.StatusCode != 200 {
			return false, ""
		}
		return resp.Header.Get("X-3fsrf-Leader") == "true", string(body)
	}
	first := ""
	leader := -1
	waitFor := func(cond func() bool) {
		err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 42*time.Second, true, func(context.Context) (bool, error) { return cond(), nil })
		if err != nil {
			t.Fatalf("condition failed: %v, cluster status %+v", err, cluster.Status)
		}
	}
	waitFor(func() bool {
		if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil || !cluster.Status.SnapshotComplete {
			return false
		}
		l1, a := read(0, "/snapshot/summary?cluster=lab")
		l2, b := read(1, "/snapshot/summary?cluster=lab")
		if a == "" || b != a || l1 == l2 {
			return false
		}
		first = cluster.Status.LatestSnapshotHash
		leader = 0
		if l2 {
			leader = 1
		}
		return true
	})
	_, caps := read(1-leader, "/capabilities?cluster=lab")
	_, view := read(1-leader, "/api/v1/overview?cluster=lab")
	if cluster.Status.ObservationPolicyHash == "" || !strings.Contains(view, cluster.Status.ObservationPolicyHash) || !strings.Contains(caps, cluster.Status.ObservationPolicyHash) {
		t.Fatal("follower did not resolve pinned policy", view, caps)
	}
	if !strings.Contains(caps, "ListChains") || !strings.Contains(caps, first) {
		t.Fatalf("capabilities missing or stale %s", caps)
	}
	_, zip := read(1-leader, "/snapshot/export?cluster=lab")
	if len(zip) < 2 || zip[:2] != "PK" {
		t.Fatal("follower export unavailable")
	}
	checked(t, replicas[leader].Process.Kill())
	if err := replicas[leader].Wait(); err == nil {
		t.Fatal("expected forced termination")
	}
	waitFor(func() bool {
		isLeader, body := read(1-leader, "/snapshot/summary?cluster=lab")
		if !isLeader || body == "" {
			return false
		}
		if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil {
			return false
		}
		return cluster.Status.LatestSnapshotHash != first && cluster.Status.SnapshotComplete
	})
	// Keep the previous publication intact while the volume is unavailable.
	store := filepath.Join(dir, "store")
	saved := filepath.Join(dir, "detached")
	checked(t, os.Rename(store, saved))
	checked(t, os.WriteFile(store, []byte("unavailable"), 0600))
	last := cluster.Status.LatestSnapshotHash
	waitFor(func() bool {
		if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil {
			return false
		}
		_, summary := read(1-leader, "/snapshot/summary?cluster=lab")
		_, caps := read(1-leader, "/capabilities?cluster=lab")
		return cluster.Status.ConsecutiveFailures > 0 && !cluster.Status.SnapshotComplete &&
			cluster.Status.LatestSnapshotHash == last && summary == "" && strings.Contains(caps, `"lastCaptureComplete":false`)
	})
	checked(t, os.Remove(store))
	checked(t, os.Rename(saved, store))
	waitFor(func() bool {
		if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil {
			return false
		}
		isLeader, body := read(1-leader, "/snapshot/summary?cluster=lab")
		return isLeader && cluster.Status.SnapshotComplete && cluster.Status.ConsecutiveFailures == 0 &&
			cluster.Status.LatestSnapshotHash != last && strings.Contains(body, cluster.Status.LatestSnapshotHash)
	})
	t.Log(fmt.Sprintf("replica %d took over and published a new snapshot", 1-leader))
}
