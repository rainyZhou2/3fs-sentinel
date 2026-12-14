package cli

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type reviewOptions struct {
	server, tokenFile, expected, output string
}

func onlinePlanReview(verb string) *cobra.Command {
	var namespace, kubeconfig string
	var options reviewOptions
	cmd := &cobra.Command{Use: verb + " <name>", Short: "Review a verified online simulation", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		key := client.ObjectKey{Namespace: namespace, Name: args[0]}
		if verb == "export" && strings.TrimSpace(options.output) == "" {
			return exit(2, fmt.Errorf("output directory required"))
		}
		c, err := kubernetesClient(kubeconfig, key)
		if err != nil {
			return exit(2, err)
		}
		return options.run(cmd, verb, c, key)
	}}
	f := cmd.Flags()
	f.StringVar(&namespace, "namespace", "default", "namespace")
	f.StringVar(&kubeconfig, "kubeconfig", clientcmd.RecommendedHomeFile, "kubeconfig path")
	f.StringVar(&options.server, "server", "", "controller HTTPS endpoint")
	f.StringVar(&options.tokenFile, "token-file", "", "API token file with mode 0600")
	f.StringVar(&options.expected, "analysis-hash", "", "pin a previously reviewed analysis hash")
	_ = cmd.MarkFlagRequired("server")
	_ = cmd.MarkFlagRequired("token-file")
	if verb == "export" {
		f.StringVarP(&options.output, "output", "o", "", "new analysis artifact directory")
		_ = cmd.MarkFlagRequired("output")
	}
	return cmd
}

func currentSimulation(p *v1alpha1.StorageMaintenancePlan) bool {
	s := p.Status
	a := p.Spec.Approval
	now := time.Now()
	if p.DeletionTimestamp != nil || p.UID == "" || p.ResourceVersion == "" || p.Generation <= 0 ||
		s.Binding.PlanUID != string(p.UID) || s.Binding.Generation != p.Generation ||
		s.Phase != "Simulated" || a != (v1alpha1.ApprovalSpec{Required: a.Required}) ||
		p.Spec.Snapshot.ObservedAt.IsZero() || p.Spec.Snapshot.ObservedAt.After(now) || now.Unix() >= s.ValidUntilUnix {
		return false
	}
	hash, err := model.CanonicalHash(p.Spec)
	return err == nil && hash == s.Binding.SpecHash && artifact.ValidHash(s.Binding.InputHash) &&
		artifact.ValidHash(s.Binding.PolicyHash) && artifact.ValidHash(p.Spec.Snapshot.Hash)
}

func (o reviewOptions) run(cmd *cobra.Command, verb string, c client.Reader, key client.ObjectKey) error {
	ctx, cancel := context.WithTimeout(cmd.Context(), 90*time.Second)
	defer cancel()
	var p v1alpha1.StorageMaintenancePlan
	if err := c.Get(ctx, key, &p); err != nil {
		return exit(5, err)
	}
	if !currentSimulation(&p) || client.ObjectKeyFromObject(&p) != key {
		return exit(4, fmt.Errorf("review requires a current simulated plan"))
	}
	hash := p.Status.AnalysisArtifactHash
	if !artifact.ValidHash(hash) || o.expected != "" && o.expected != hash {
		return exit(3, fmt.Errorf("missing or mismatched analysis hash"))
	}
	parent := os.TempDir()
	if o.output != "" {
		if _, err := os.Lstat(o.output); !os.IsNotExist(err) {
			return exit(2, fmt.Errorf("output already exists or is inaccessible"))
		}
		parent = filepath.Dir(o.output)
	}
	query := url.Values{"namespace": {p.Namespace}, "uid": {string(p.UID)}, "hash": {hash}}
	route := "/plans/" + url.PathEscape(p.Name) + "/analysis/export?" + query.Encode()
	limits := artifact.DefaultLimits()
	limit := int64(limits.MaxRecordBytes) + limits.MaxManifestBytes + (1 << 20)
	return downloadArchive(ctx, o.server, o.tokenFile, route, parent, limit, func(path string) error {
		return o.consume(ctx, cmd, verb, c, &p, path)
	})
}

func (o reviewOptions) consume(ctx context.Context, cmd *cobra.Command, verb string, c client.Reader, p *v1alpha1.StorageMaintenancePlan, path string) (result error) {
	key := client.ObjectKeyFromObject(p)
	hash := p.Status.AnalysisArtifactHash
	limits := artifact.DefaultLimits()
	parent := filepath.Dir(path)
	staging, err := os.MkdirTemp(parent, ".analysis-*")
	if err != nil {
		return exit(2, err)
	}
	defer func() {
		if err := os.RemoveAll(staging); err != nil {
			result = exit(3, errors.Join(result, err))
		}
	}()
	if err := extractArtifact(path, staging, true); err != nil {
		return exit(3, err)
	}
	a, m, err := artifact.ReadAnalysisWithManifest(staging, limits)
	if err != nil {
		return exit(3, err)
	}
	inputHash, err := model.CanonicalHash(a.Input)
	if err != nil || m.ContentHash != hash || a.SnapshotHash != p.Spec.Snapshot.Hash ||
		a.ChainConfigVersion != p.Spec.Snapshot.ConfigVersion || !p.Spec.Snapshot.ObservedAt.Time.Equal(a.ObservedAt.Truncate(time.Second)) ||
		a.PolicyHash != p.Status.Binding.PolicyHash || inputHash != p.Status.Binding.InputHash || a.FeasibleByModel != p.Status.FeasibleByModel ||
		a.Input.Policy.Name != p.Spec.PolicyRef || a.Input.Policy.ClusterRef != p.Spec.ClusterRef {
		return exit(3, fmt.Errorf("analysis does not match simulation inputs"))
	}
	var current v1alpha1.StorageMaintenancePlan
	if err := c.Get(ctx, key, &current); err != nil {
		return exit(5, err)
	}
	if !currentSimulation(&current) || current.ResourceVersion != p.ResourceVersion || current.UID != p.UID || current.Status.AnalysisArtifactHash != hash || ctx.Err() != nil {
		return exit(4, fmt.Errorf("plan changed or expired during review"))
	}
	report := map[string]any{"plan": key.String(), "uid": p.UID, "generation": p.Generation, "analysisHash": hash, "snapshotHash": a.SnapshotHash, "validUntilUnix": p.Status.ValidUntilUnix, "feasibleByModel": a.FeasibleByModel, "verified": true}
	switch verb {
	case "export":
		if err := os.Rename(staging, o.output); err != nil {
			return exit(3, err)
		}
		report["output"] = o.output
	case "inspect":
		report["analysis"] = a
		report["manifest"] = m
	case "diff":
		report["baseline"] = a.Baseline
		report["candidate"] = a.Candidate
		report["atRiskChainsDelta"] = a.Candidate.AtRiskChains - a.Baseline.AtRiskChains
		report["findingsDelta"] = len(a.Candidate.Findings) - len(a.Baseline.Findings)
	case "explain":
		if a.Maintenance != nil {
			report["maintenance"] = a.Maintenance
		}
		report["checks"] = a.Checks
		report["guardrails"] = a.Input.Policy.Guardrails
		report["actions"] = a.Input.Actions
		report["evidenceLevel"] = a.EvidenceLevel
		report["limitations"] = a.Limitations
		report["findings"] = a.Candidate.Findings
		report["chunkLevelVerified"] = a.ChunkLevelVerified
	default:
		return exit(2, fmt.Errorf("unknown review command"))
	}
	return printJSON(cmd, report)
}
