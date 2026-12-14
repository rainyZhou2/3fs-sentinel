//go:build integration

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestHelmEffectivePermissions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	manifests, err := exec.CommandContext(ctx, helm, "template", "primary", "../../deploy/charts/3fsrf", "--namespace", "default", "--kube-version", "1.35.0", "-f", "../../test/lab/values.yaml", "--set", "image.repository=registry.invalid/controller", "--set-string", "image.digest=sha256:"+strings.Repeat("1", 64), "--show-only", "templates/rbac.yaml").Output()
	if err != nil {
		t.Fatal(err)
	}
	e := envtest.Environment{UseExistingCluster: new(bool)}
	cfg, err := e.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := runtime.NewScheme()
	if err := core.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := rbac.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	d := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(manifests), 4096)
	var role *rbac.Role
	for {
		var raw json.RawMessage
		err := d.Decode(&raw)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		var header metav1.TypeMeta
		if err := json.Unmarshal(raw, &header); err != nil {
			t.Fatal(err)
		}
		var obj client.Object
		switch header.Kind {
		case "Role":
			role = &rbac.Role{}
			obj = role
		case "ServiceAccount":
			obj = &core.ServiceAccount{}
		case "RoleBinding":
			obj = &rbac.RoleBinding{}
		default:
			t.Fatalf("unexpected Helm object %q", header.Kind)
		}
		if err := json.Unmarshal(raw, obj); err != nil {
			t.Fatal(err)
		}
		if err := c.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	if role == nil {
		t.Fatal("missing role")
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "config")
	kube := api.Config{Clusters: map[string]*api.Cluster{"test": {Server: cfg.Host, CertificateAuthorityData: cfg.CAData}}, AuthInfos: map[string]*api.AuthInfo{"test": {ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData}}, Contexts: map[string]*api.Context{"test": {Cluster: "test", AuthInfo: "test", Namespace: "default"}}, CurrentContext: "test"}
	if err := clientcmd.WriteToFile(kube, file); err != nil {
		t.Fatal(err)
	}
	args := []string{"lab", "permissions", "--kubeconfig", file, "--namespace", "default", "--service-account", "primary-3fsrf", "--rbac", writePlan(t, string(manifests))}
	check := func(passed bool) {
		t.Helper()
		var last string
		err := wait.PollUntilContextTimeout(ctx, 200*time.Millisecond, 40*time.Second, true, func(ctx context.Context) (bool, error) {
			cmd := NewRootCommand()
			cmd.SetArgs(args)
			var buf bytes.Buffer
			cmd.SetOut(&buf)
			err := cmd.ExecuteContext(ctx)
			last = buf.String()
			var v struct {
				Passed bool
				RBAC   rbacAudit
				Checks []struct {
					Resource, Verb   string
					Actual, Expected bool
				}
			}
			if e := json.Unmarshal(buf.Bytes(), &v); e != nil {
				return false, fmt.Errorf("%v %v", e, err)
			}
			if len(v.Checks) < 40 {
				return false, fmt.Errorf("permission matrix incomplete")
			}
			if v.Passed != passed {
				t.Logf("unexpected RBAC rules: missing=%v unexpected=%v", v.RBAC.Missing, v.RBAC.Unexpected)
				return false, nil
			}
			if passed {
				return err == nil, nil
			}
			for _, check := range v.Checks {
				if check.Resource == "secrets" && check.Verb == "list" && !check.Expected && check.Actual {
					return err != nil, nil
				}
			}
			return false, nil
		})
		if err != nil {
			t.Fatalf("%v %s", err, last)
		}
	}
	check(true)
	partial := append(slices.Clone(args[:len(args)-2]), "--secret", "gateway-ca", "--configmap", "counters-config")
	var report permissionReport
	if err := json.Unmarshal(runCLI(t, 10, partial...), &report); err != nil || report.Passed || len(report.RBAC.Unexpected) != 4 || !slices.Contains(report.RBAC.Unexpected, "|secrets|get|metadata-status") {
		t.Fatal("partial named reads accepted", report.RBAC, err)
	}
	role.Rules = append(role.Rules, rbac.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"list"}})
	if err := c.Update(ctx, role); err != nil {
		t.Fatal(err)
	}
	check(false)
}
