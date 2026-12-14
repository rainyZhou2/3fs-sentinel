//go:build integration

package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestOnlinePlanExport(t *testing.T) {
	dir, p, h := reviewFixture(t)
	p.TypeMeta = metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "StorageMaintenancePlan"}
	server := httptest.NewServer(h)
	defer server.Close()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != "" {
			t.Error("controller token forwarded to Kubernetes")
		}
		var response any
		version := metav1.GroupVersionForDiscovery{GroupVersion: p.APIVersion, Version: v1alpha1.GroupVersion.Version}
		group := metav1.APIGroup{Name: v1alpha1.GroupVersion.Group, PreferredVersion: version, Versions: []metav1.GroupVersionForDiscovery{version}}
		switch r.URL.Path {
		case "/api":
			response = metav1.APIVersions{Versions: []string{"v1"}}
		case "/apis":
			response = metav1.APIGroupList{Groups: []metav1.APIGroup{group}}
		case "/apis/storage.3fsrf.io":
			response = group
		case "/apis/storage.3fsrf.io/v1alpha1":
			response = metav1.APIResourceList{GroupVersion: p.APIVersion, APIResources: []metav1.APIResource{{Name: "storagemaintenanceplans", Kind: p.Kind, Namespaced: true}}}
		case "/apis/storage.3fsrf.io/v1alpha1/namespaces/default/storagemaintenanceplans/p":
			response = p
		default:
			http.NotFound(w, r)
			return
		}
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Error(err)
		}
	}))
	defer api.Close()
	kubeconfig := writePlan(t, fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: isolated
  cluster:
    server: %s
contexts:
- name: test
  context:
    cluster: isolated
    user: reviewer
current-context: test
users:
- name: reviewer
  user: {}
`, api.URL))
	output := filepath.Join(t.TempDir(), "analysis")
	args := []string{"plan", "export", p.Name, "--kubeconfig", kubeconfig, "--server", server.URL, "-o", output}
	runCLI(t, 5, append(args, "--token-file", writePlan(t, "wrong"))...)
	runCLI(t, 3, append(args, "--token-file", writePlan(t, "test"), "--analysis-hash", p.Spec.Snapshot.Hash)...)
	runCLI(t, 0, append(args, "--token-file", writePlan(t, "test"), "--analysis-hash", p.Status.AnalysisArtifactHash)...)
	runCLI(t, 0, "plan", "replay", "--input", dir, "--analysis", output)
}
