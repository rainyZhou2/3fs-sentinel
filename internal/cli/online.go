package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const maxExportBytes = 10 << 30

func onlineSnapshotExport() *cobra.Command {
	var server, cluster, tokenFile, output string
	command := &cobra.Command{Use: "export", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, args []string) error {
		if strings.TrimSpace(cluster) == "" || len(cluster) > 253 || strings.TrimSpace(output) == "" {
			return exit(2, fmt.Errorf("invalid cluster ID or output path"))
		}
		if _, err := os.Lstat(output); !os.IsNotExist(err) {
			return exit(2, fmt.Errorf("output already exists or is inaccessible"))
		}
		if err := downloadArchive(cmd.Context(), server, tokenFile, "/snapshot/export?cluster="+url.QueryEscape(cluster), filepath.Dir(output), maxExportBytes, func(path string) error {
			return exit(3, publishExport(path, output, cluster))
		}); err != nil {
			return err
		}
		return printJSON(cmd, map[string]string{"snapshot": output, "verified": "true"})
	}}
	command.Flags().StringVar(&server, "server", "", "controller HTTPS endpoint")
	command.Flags().StringVar(&cluster, "cluster", "", "cluster ID")
	command.Flags().StringVar(&tokenFile, "token-file", "", "API token file with mode 0600")
	command.Flags().StringVarP(&output, "output", "o", "", "output directory")
	for _, name := range []string{"server", "cluster", "token-file", "output"} {
		_ = command.MarkFlagRequired(name)
	}
	return command
}

func onlinePlanGet() *cobra.Command {
	var namespace, kubeconfig string
	command := &cobra.Command{Use: "get <name>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		key := types.NamespacedName{Namespace: namespace, Name: args[0]}
		c, err := kubernetesClient(kubeconfig, key)
		if err != nil {
			return exit(2, err)
		}
		var plan v1alpha1.StorageMaintenancePlan
		if err := c.Get(cmd.Context(), key, &plan); err != nil {
			return exit(5, err)
		}
		plan.Spec.Approval.Proof = ""
		plan.ManagedFields = nil
		return printJSON(cmd, plan)
	}}
	command.Flags().StringVar(&namespace, "namespace", "default", "namespace")
	command.Flags().StringVar(&kubeconfig, "kubeconfig", clientcmd.RecommendedHomeFile, "kubeconfig path")
	return command
}

func onlinePlanApprove() *cobra.Command {
	var namespace, kubeconfig, expected string
	command := &cobra.Command{Use: "approve <name>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		key := types.NamespacedName{Namespace: namespace, Name: args[0]}
		c, err := kubernetesClient(kubeconfig, key)
		if err != nil {
			return exit(2, err)
		}
		if err := submitApproval(cmd.Context(), c, key, expected); err != nil {
			return err
		}
		return printJSON(cmd, map[string]string{"plan": args[0], "approval": "submitted"})
	}}
	command.Flags().StringVar(&namespace, "namespace", "default", "namespace")
	command.Flags().StringVar(&kubeconfig, "kubeconfig", clientcmd.RecommendedHomeFile, "kubeconfig path")
	command.Flags().StringVar(&expected, "analysis-hash", "", "require this reviewed analysis hash")
	_ = command.MarkFlagRequired("analysis-hash")
	return command
}

func submitApproval(ctx context.Context, c client.Client, key types.NamespacedName, expected string) error {
	var plan v1alpha1.StorageMaintenancePlan
	if err := c.Get(ctx, key, &plan); err != nil {
		return exit(5, err)
	}
	status := plan.Status
	if !currentSimulation(&plan) || client.ObjectKeyFromObject(&plan) != key {
		return exit(4, fmt.Errorf("approval requires a current simulated plan"))
	}
	if !status.FeasibleByModel {
		return exit(10, fmt.Errorf("analysis failed guardrails"))
	}
	if !artifact.ValidHash(status.AnalysisArtifactHash) || status.AnalysisArtifactHash != expected {
		return exit(3, fmt.Errorf("missing or mismatched analysis hash"))
	}
	plan.Spec.Approval.Approved = true
	plan.Spec.Approval.ReviewedAnalysisHash = expected
	return exit(5, c.Update(ctx, &plan))
}

func kubernetesClient(kubeconfig string, key types.NamespacedName) (client.Client, error) {
	if len(validation.IsDNS1123Label(key.Namespace)) != 0 || len(validation.IsDNS1123Subdomain(key.Name)) != 0 {
		return nil, fmt.Errorf("invalid namespace or plan name")
	}
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, err
	}
	config.Timeout = 30 * time.Second
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	return client.New(config, client.Options{Scheme: scheme})
}

func readToken(path string) (string, error) {
	data, err := readInput(path, 64<<10, true)
	if err != nil {
		return "", err
	}
	token := strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r")
	if token == "" || strings.IndexFunc(token, func(c rune) bool { return c < 33 || c > 126 }) != -1 {
		return "", fmt.Errorf("invalid token file")
	}
	return token, nil
}

func validateHTTPS(endpoint string) error {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.Fragment != "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Opaque != "" {
		return fmt.Errorf("invalid controller endpoint")
	}
	if parsed.Scheme == "https" {
		return nil
	}
	if parsed.Scheme == "http" && (parsed.Hostname() == "localhost" || parsed.Hostname() == "127.0.0.1" || parsed.Hostname() == "::1") {
		return nil
	}
	return fmt.Errorf("controller endpoint must use HTTPS")
}

func controllerGET(ctx context.Context, server, tokenFile, route string) (*http.Response, error) {
	if err := validateHTTPS(server); err != nil {
		return nil, exit(2, err)
	}
	token, err := readToken(tokenFile)
	if err != nil {
		return nil, exit(2, err)
	}
	endpoint := strings.TrimRight(server, "/") + route
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, exit(2, err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	transport := &http.Client{Timeout: 60 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := transport.Do(request)
	if err != nil {
		return nil, exit(5, err)
	}
	return response, nil
}
func downloadArchive(ctx context.Context, server, tokenFile, route, parent string, limit int64, consume func(string) error) (result error) {
	response, err := controllerGET(ctx, server, tokenFile, route)
	if err != nil {
		return err
	}
	defer func() {
		if err := response.Body.Close(); err != nil {
			result = errors.Join(result, err)
		}
	}()
	if response.StatusCode != http.StatusOK {
		return exit(5, fmt.Errorf("artifact export returned HTTP %d", response.StatusCode))
	}
	if response.ContentLength > limit {
		return exit(3, fmt.Errorf("export exceeds download limit"))
	}
	if err := os.MkdirAll(parent, 0700); err != nil {
		return exit(2, err)
	}
	temp, err := os.CreateTemp(parent, ".artifact-*.zip")
	if err != nil {
		return exit(2, err)
	}
	defer func() {
		if err := os.Remove(temp.Name()); err != nil {
			result = errors.Join(result, err)
		}
	}()
	n, err := io.Copy(temp, io.LimitReader(response.Body, limit+1))
	if err = errors.Join(err, temp.Close()); err != nil {
		return exit(5, err)
	}
	if n > limit {
		return exit(3, fmt.Errorf("export exceeds download limit"))
	}
	return consume(temp.Name())
}
