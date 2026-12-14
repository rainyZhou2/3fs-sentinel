package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
)

type forecast struct {
	Criteria         *drillCriteria `json:"criteria,omitempty"`
	Version          string         `json:"version"`
	Cluster          string         `json:"clusterId"`
	PreparedAt       time.Time      `json:"preparedAt"`
	ValidUntil       time.Time      `json:"validUntil"`
	BaselineHash     string         `json:"baselineHash"`
	AnalysisHash     string         `json:"analysisHash"`
	PolicyHash       string         `json:"policyHash"`
	SimulatorVersion string         `json:"simulatorVersion"`
	Action           model.Action   `json:"action"`
	Feasible         bool           `json:"feasibleByModel"`
}

func prepareCommand(policy *string) *cobra.Command {
	var server, token, cluster, output, criteriaFile string
	cmd := &cobra.Command{Use: "prepare <Node|SSD|Rack|NetworkDomain> <id>", Short: "Save a current forecast before an independently managed drill", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) (result error) {
		action := model.Action{Type: model.ActionType("Fail" + canonicalKind(args[0])), ResourceID: args[1]}
		if action.Validate() != nil || len(args[1]) > 512 || strings.TrimSpace(cluster) == "" || len(cluster) > 128 || strings.TrimSpace(output) == "" {
			return exit(2, fmt.Errorf("invalid cluster, output or drill resource"))
		}
		var criteria *drillCriteria
		if cmd.Flags().Changed("criteria") {
			c, err := readCriteria(criteriaFile)
			if err != nil {
				return exit(2, err)
			}
			criteria = c
		}
		if _, err := os.Lstat(output); !os.IsNotExist(err) {
			return exit(2, fmt.Errorf("output must be a new directory"))
		}
		staging, err := os.MkdirTemp(filepath.Dir(output), ".incoming-drill-")
		if err != nil {
			return exit(3, err)
		}
		defer func() {
			if err := os.RemoveAll(staging); err != nil {
				result = errors.Join(result, err)
			}
		}()
		ctx, cancel := context.WithTimeout(cmd.Context(), 3*time.Minute)
		defer cancel()
		before := filepath.Join(staging, "baseline")
		if err := downloadArchive(ctx, server, token, "/snapshot/export?cluster="+url.QueryEscape(cluster), staging, maxExportBytes, func(path string) error { return exit(3, publishExport(path, before, cluster)) }); err != nil {
			return err
		}
		s, m, p, g, err := loadGraph(before, *policy)
		if err != nil {
			return err
		}
		in, err := maintenance.Baseline(s, m.ContentHash, p, time.Now())
		if err != nil {
			return exit(4, err)
		}
		validUntil := planner.ValidUntil(s, p)
		if criteria != nil {
			validUntil, err = verifyStage(ctx, "baseline", g, p, m.ContentHash, criteria.Release)
			if err != nil {
				return err
			}
		} else {
			positions, usable, err := g.PositionCoverage(ctx, p)
			if err != nil {
				return exit(4, err)
			}
			if positions == 0 || positions != usable || len(s.Recoveries) > 0 {
				return exit(10, fmt.Errorf("incomplete position coverage or ongoing recovery"))
			}
			checks, err := simulator.Diagnose(ctx, g, p)
			if err != nil {
				return exit(4, err)
			}
			for _, c := range checks {
				if c.Status != "Pass" && c.Status != "NotApplicable" {
					return exit(10, fmt.Errorf("baseline failed %s", c.Dimension))
				}
			}
		}
		in.Actions = []model.Action{action}
		prediction, err := (simulator.Simulator{}).Simulate(ctx, s, in)
		if err != nil {
			return exit(4, err)
		}
		meta, err := artifact.WriteAnalysis(filepath.Join(staging, "analysis"), &prediction)
		if err != nil {
			return exit(3, err)
		}
		current, err := currentCapture(ctx, server, token, cluster, m.ContentHash, m.ConfigVersion, in.PolicyHash, criteria != nil)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		if !current || !now.Before(validUntil) {
			return exit(10, fmt.Errorf("baseline expired, changed or no longer ready"))
		}
		record := forecast{Version: "v1", Cluster: cluster, PreparedAt: now, ValidUntil: validUntil, BaselineHash: m.ContentHash, AnalysisHash: meta.ContentHash, PolicyHash: in.PolicyHash, SimulatorVersion: in.SimulatorVersion, Action: action, Feasible: prediction.FeasibleByModel}
		if criteria != nil {
			record.Version, record.Criteria = criteria.Version, criteria
		}
		data, err := json.MarshalIndent(record, "", "  ")
		if err != nil {
			return exit(3, err)
		}
		if err := os.WriteFile(filepath.Join(staging, "prediction.json"), append(data, '\n'), 0600); err != nil {
			return exit(3, err)
		}
		if err := os.Rename(staging, output); err != nil {
			return exit(3, err)
		}
		if err := printJSON(cmd, record); err != nil {
			return err
		}
		if !record.Feasible {
			return exit(10, fmt.Errorf("forecast saved with blocked guardrails"))
		}
		return nil
	}}
	cmd.Flags().StringVar(&criteriaFile, "criteria", "", "v2 or v3 trial criteria pinned before the event")
	cmd.Flags().StringVar(&server, "server", "", "controller HTTPS endpoint")
	cmd.Flags().StringVar(&token, "token-file", "", "protected bearer token file")
	cmd.Flags().StringVar(&cluster, "cluster", "", "3FS cluster ID")
	cmd.Flags().StringVarP(&output, "output", "o", "", "new evidence directory")
	for _, name := range []string{"server", "token-file", "cluster", "output"} {
		_ = cmd.MarkFlagRequired(name)
	}
	return cmd
}
