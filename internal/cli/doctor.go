package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/spf13/cobra"
)

type diagnostic struct {
	model.FeasibilityCheck
	Remediation string `json:"remediation,omitempty"`
}
type diagnosis struct {
	Hash            string       `json:"snapshotHash"`
	Release         string       `json:"release"`
	Parser          string       `json:"parser"`
	AssessedAt      time.Time    `json:"assessedAt"`
	ValidUntil      time.Time    `json:"validUntil"`
	Positions       int          `json:"positions"`
	UsablePositions int          `json:"usablePositions"`
	Missing         int          `json:"missingDataCount"`
	Ready           bool         `json:"ready"`
	Checks          []diagnostic `json:"checks"`
}

func doctorCommand() *cobra.Command {
	var input, policyFile, server, tokenFile, cluster string
	cmd := &cobra.Command{Use: "doctor", Short: "Check current evidence for recommendations against a verified snapshot", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) (result error) {
		ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
		defer cancel()
		dir := input
		if server != "" {
			if len(cluster) > 128 || strings.TrimSpace(cluster) == "" {
				return exit(2, fmt.Errorf("invalid cluster ID"))
			}
			tmp, err := os.MkdirTemp("", "3fsrf-doctor-")
			if err != nil {
				return exit(3, err)
			}
			defer func() {
				if err := os.RemoveAll(tmp); err != nil {
					result = errors.Join(result, err)
				}
			}()
			dir = filepath.Join(tmp, "snapshot")
			if err := downloadArchive(ctx, server, tokenFile, "/snapshot/export?cluster="+url.QueryEscape(cluster), tmp, maxExportBytes, func(file string) error { return exit(3, publishExport(file, dir, cluster)) }); err != nil {
				return err
			}
		}
		s, m, p, g, err := loadGraph(dir, policyFile)
		if err != nil {
			return err
		}
		checks, err := simulator.Diagnose(ctx, g, p)
		if err != nil {
			return exit(4, err)
		}
		report := diagnosis{Hash: m.ContentHash, Release: m.Release, Parser: m.ParserVersion, ValidUntil: planner.ValidUntil(s, p), Missing: len(s.MissingData), Ready: true}
		var window model.TargetMetrics
		for _, chain := range s.Chains {
			if err := ctx.Err(); err != nil {
				return exit(4, err)
			}
			for _, id := range chain.OrderedTargetIDs {
				t, _ := g.Target(id)
				if t.State != model.Serving {
					continue
				}
				report.Positions++
				metric, ok := g.MetricsForChainTarget(chain.ID, id)
				total, hasTotal := g.MetricsForTarget(id)
				if !ok || !hasTotal || !metric.UsableAt(s.CreatedAt, p) || !total.UsableAt(s.CreatedAt, p) || !metric.Aligned(total) {
					continue
				}
				if window.WindowEnd.IsZero() {
					window = metric
				}
				if window.Aligned(metric) {
					report.UsablePositions++
				}
			}
		}

		add := func(name, why string, valid bool) {
			c := model.FeasibilityCheck{Dimension: name, Status: "Pass"}
			if !valid {
				c.Status = "Blocked"
				c.Reasons = []string{why}
			}
			checks = append(checks, c)
		}
		if server != "" {
			valid, err := currentCapture(ctx, server, tokenFile, cluster, m.ContentHash, m.ConfigVersion)
			if err != nil {
				return err
			}
			add("LatestCapture", "last observation failed or changed during diagnosis", valid)
		}
		report.AssessedAt = time.Now().UTC()
		add("PositionCoverage", "missing or misaligned per-chain traffic", report.Positions > 0 && report.Positions == report.UsablePositions)
		add("Freshness", "expired snapshot or future capture time", !s.CreatedAt.After(report.AssessedAt) && report.AssessedAt.Before(report.ValidUntil))
		add("Policy", "policy does not permit recommendations", p.Mode == "recommend" && slices.Contains(p.Guardrails.AllowedActions, "Recommend"))
		remedies := map[string]string{
			"LatestCapture":     "Inspect StorageCluster readiness and capture failures, then fetch the latest snapshot again.",
			"Snapshot":          "Check missing-data.jsonl, version agreement and collection deadlines. Capture again.",
			"Freshness":         "Refresh all sources and compare source timestamps with the policy age.",
			"Topology":          "Verify node heartbeats, target states, SSD mapping and required failure domains.",
			"ManagementPath":    "Check the gateway certificate, read queries and management status.",
			"MetadataPath":      "Configure foundationDBSecretRef and an image containing fdbcli. Verify status json.",
			"DataPath":          "Check telemetrySecretRef, device health and explicit dataPathHealthy evidence.",
			"ObservabilityPath": "Verify ClickHouse counters, aliases, time coverage and query budget.",
			"Traffic":           "Check measured safe capacity, background load, baseline window and projected utilization.",
			"PositionCoverage":  "Supply aligned read/write counters per chain and shared target with reconciled totals.",
			"Recovery":          "Check syncing targets, pending bytes, source, destination, path budgets and task limits.",
			"Policy":            "Review policy mode and Recommend permission with the operator.",
		}
		for _, c := range checks {
			d := diagnostic{FeasibilityCheck: c}
			if c.Status != "Pass" && c.Status != "NotApplicable" {
				report.Ready = false
				d.Remediation = remedies[c.Dimension]
			}
			report.Checks = append(report.Checks, d)
		}
		if err := printJSON(cmd, report); err != nil {
			return err
		}
		if !report.Ready {
			return exit(10, fmt.Errorf("recommendation prerequisites unmet"))
		}
		return nil
	}}
	cmd.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	cmd.Flags().StringVar(&policyFile, "policy", "", "policy YAML")
	cmd.Flags().StringVar(&server, "server", "", "controller HTTPS endpoint with export enabled")
	cmd.Flags().StringVar(&tokenFile, "token-file", "", "protected bearer token file")
	cmd.Flags().StringVar(&cluster, "cluster", "", "controller cluster ID")
	cmd.MarkFlagsOneRequired("input", "server")
	cmd.MarkFlagsMutuallyExclusive("input", "server")
	cmd.MarkFlagsRequiredTogether("server", "cluster", "token-file")
	return cmd
}

func currentCapture(ctx context.Context, server, tokenFile, cluster, hash, version string) (bool, error) {
	resp, err := controllerGET(ctx, server, tokenFile, "/capabilities?cluster="+url.QueryEscape(cluster))
	if err != nil {
		return false, err
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err = errors.Join(err, resp.Body.Close()); err != nil {
		return false, exit(5, err)
	}
	var v struct {
		Complete bool   `json:"lastCaptureComplete"`
		Hash     string `json:"snapshotHash"`
		Version  string `json:"configVersion"`
	}
	if resp.StatusCode != 200 || len(data) > 65536 || json.Unmarshal(data, &v) != nil {
		return false, exit(5, fmt.Errorf("invalid capture status response"))
	}
	return v.Complete && v.Hash == hash && v.Version == version, nil
}
