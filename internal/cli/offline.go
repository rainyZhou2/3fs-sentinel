package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/blastradius"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/chainrisk"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/redirection"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/optimizer"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
)

func snapshotCommand() *cobra.Command {
	command := &cobra.Command{Use: "snapshot", Short: "Verify or export reliability snapshots"}
	var input string
	verify := &cobra.Command{Use: "verify", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, args []string) error {
		_, manifest, err := artifact.ReadSnapshot(input, artifact.DefaultLimits())
		if err != nil {
			return exit(3, err)
		}
		return printJSON(cmd, manifest)
	}}
	verify.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	_ = verify.MarkFlagRequired("input")
	command.AddCommand(verify, onlineSnapshotExport(), directCapture())
	return command
}
func chainCommand() *cobra.Command {
	command := &cobra.Command{Use: "chain", Short: "Analyze chain reliability"}
	var input, policyFile string
	risk := &cobra.Command{Use: "risk", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, args []string) error {
		_, _, p, g, err := loadGraph(input, policyFile)
		if err != nil {
			return err
		}
		findings, err := (chainrisk.Analyzer{}).Analyze(cmd.Context(), g, p)
		if err != nil {
			return exit(4, err)
		}
		if err := printJSON(cmd, findings); err != nil {
			return err
		}
		if hasCritical(findings) {
			return exit(10, fmt.Errorf("guardrail failed"))
		}
		return nil
	}}
	risk.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	risk.Flags().StringVar(&policyFile, "policy", "", "policy YAML")
	_ = risk.MarkFlagRequired("input")
	command.AddCommand(risk)
	return command
}
func blastRadiusCommand() *cobra.Command {
	var input, policyFile string
	command := &cobra.Command{Use: "blast-radius <SSD|Node|Rack|NetworkDomain> <id>", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
		_, _, p, g, err := loadGraph(input, policyFile)
		if err != nil {
			return err
		}
		result, err := (blastradius.Analyzer{}).Analyze(cmd.Context(), g, p, canonicalKind(args[0]), args[1])
		if err != nil {
			return exit(2, err)
		}
		return printJSON(cmd, result)
	}}
	command.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	command.Flags().StringVar(&policyFile, "policy", "", "policy YAML")
	_ = command.MarkFlagRequired("input")
	return command
}
func redirectionCommand() *cobra.Command {
	var input, policyFile string
	command := &cobra.Command{Use: "redirection <SSD|Node|Rack|NetworkDomain> <id>", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
		_, _, p, g, err := loadGraph(input, policyFile)
		if err != nil {
			return err
		}
		result, err := (redirection.Analyzer{}).Analyze(cmd.Context(), g, p, canonicalKind(args[0]), args[1])
		if err != nil {
			return exit(2, err)
		}
		if err := printJSON(cmd, result); err != nil {
			return err
		}
		if len(result.Blast.AffectedChainIDs) == 0 || len(result.Models) == 0 {
			return exit(10, fmt.Errorf("missing redirection evidence"))
		}
		for _, impact := range result.Blast.ChainImpacts {
			if impact.BelowPolicy {
				return exit(10, fmt.Errorf("insufficient serving targets"))
			}
		}
		for _, scenario := range result.Models {
			if len(scenario.Loads) == 0 {
				return exit(10, fmt.Errorf("missing load estimates"))
			}
			for _, load := range scenario.Loads {
				if !load.Utilization.Known || load.Hotspot {
					return exit(10, fmt.Errorf("guardrail failed"))
				}
			}
		}
		return nil
	}}
	command.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	command.Flags().StringVar(&policyFile, "policy", "", "policy YAML")
	_ = command.MarkFlagRequired("input")
	return command
}
func recoveryCommand() *cobra.Command {
	var input, policyFile string
	estimate := &cobra.Command{Use: "estimate target <id>", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
		if args[0] != "target" {
			return exit(2, fmt.Errorf("only target estimates are supported"))
		}
		snapshot, _, p, g, err := loadGraph(input, policyFile)
		if err != nil {
			return err
		}
		tasks := make(map[string]bool)
		for _, task := range snapshot.Recoveries {
			if task.DestinationTargetID == args[1] || task.SourceTargetID == args[1] {
				tasks[task.ID] = true
			}
		}
		if len(tasks) == 0 {
			return exit(4, fmt.Errorf("no recovery task data for target %s", args[1]))
		}
		result, err := (recovery.Analyzer{}).Analyze(cmd.Context(), g, p, snapshot.Recoveries)
		if err != nil {
			return exit(4, err)
		}
		selected := result[:0]
		unknown := false
		for _, r := range result {
			if tasks[r.TaskID] {
				selected = append(selected, r)
				unknown = unknown || !r.RecoverySeconds.Known || !r.EffectiveBandwidth.Known
			}
		}
		if len(selected) != len(tasks) {
			return exit(4, fmt.Errorf("missing recovery results"))
		}
		if err := printJSON(cmd, selected); err != nil {
			return err
		}
		if unknown {
			return exit(10, fmt.Errorf("recovery estimate unknown"))
		}
		return nil
	}}
	estimate.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	estimate.Flags().StringVar(&policyFile, "policy", "", "policy YAML")
	_ = estimate.MarkFlagRequired("input")
	command := &cobra.Command{Use: "recovery"}
	command.AddCommand(estimate)
	return command
}
func planCommand() *cobra.Command {
	command := &cobra.Command{Use: "plan", Short: "Simulate, replay, inspect or approve maintenance plans"}
	var input, policyFile, file, output, actionFile string
	simulate := &cobra.Command{Use: "simulate", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, args []string) error {
		snapshot, manifest, p, err := loadSnapshot(input, policyFile)
		if err != nil {
			return err
		}
		plan, actions, err := readSimulation(file, actionFile, manifest, p)
		if err != nil {
			return exit(2, err)
		}
		if err := planner.ValidateBaseline(&plan, snapshot, p, manifest.ContentHash, snapshot.CreatedAt); err != nil {
			return exit(4, err)
		}
		policyHash, err := model.CanonicalHash(p)
		if err != nil {
			return exit(2, err)
		}
		analysis, err := (simulator.Simulator{}).Simulate(cmd.Context(), snapshot, model.SimulationInput{SnapshotHash: manifest.ContentHash, ChainConfigVersion: snapshot.ConfigVersion, PolicyHash: policyHash, SimulatorVersion: simulator.Version, Policy: p, Actions: actions})
		if err != nil {
			return exit(4, err)
		}
		if output != "" {
			if _, err := artifact.WriteAnalysis(output, &analysis); err != nil {
				return exit(3, err)
			}
		}
		report := struct {
			model.AnalysisBundle
			Offline    bool      `json:"offline"`
			AssessedAt time.Time `json:"assessedAt"`
		}{analysis, true, snapshot.CreatedAt}
		if err := printJSON(cmd, report); err != nil {
			return err
		}
		if !analysis.FeasibleByModel {
			return exit(10, fmt.Errorf("guardrail failed"))
		}
		return nil
	}}
	simulate.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	simulate.Flags().StringVar(&policyFile, "policy", "", "policy YAML")
	simulate.Flags().StringVarP(&file, "file", "f", "", "maintenance plan YAML")
	simulate.Flags().StringVarP(&output, "output", "o", "", "publish a replayable analysis artifact in a new directory")
	_ = simulate.MarkFlagRequired("input")
	simulate.Flags().StringVar(&actionFile, "actions", "", "ordered JSON array of actions for offline simulation")
	simulate.MarkFlagsOneRequired("file", "actions")
	simulate.MarkFlagsMutuallyExclusive("file", "actions")
	var analysisDir string
	replay := &cobra.Command{Use: "replay", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, args []string) error {
		snapshot, manifest, _, err := loadSnapshot(input, "")
		if err != nil {
			return err
		}
		_, _, actualHash, err := replayAnalysis(cmd.Context(), snapshot, manifest, analysisDir)
		if err != nil {
			return err
		}
		return printJSON(cmd, map[string]string{"replay": "identical", "hash": actualHash})
	}}
	replay.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	replay.Flags().StringVar(&analysisDir, "analysis", "", "analysis artifact directory")
	_ = replay.MarkFlagRequired("input")
	_ = replay.MarkFlagRequired("analysis")
	var chainID string
	var maxEvaluations int
	optimize := &cobra.Command{Use: "optimize", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, args []string) error {
		snapshot, manifest, p, g, err := loadGraph(input, policyFile)
		if err != nil {
			return err
		}
		if _, ok := g.Chain(chainID); !ok || maxEvaluations < 1 || maxEvaluations > optimizer.MaxEvaluationLimit {
			return exit(2, fmt.Errorf("invalid chain or evaluation budget"))
		}
		policyHash, err := model.CanonicalHash(p)
		if err != nil {
			return exit(2, err)
		}
		result, err := (optimizer.Optimizer{}).Optimize(cmd.Context(), snapshot, model.SimulationInput{SnapshotHash: manifest.ContentHash, ChainConfigVersion: snapshot.ConfigVersion, PolicyHash: policyHash, SimulatorVersion: simulator.Version, Policy: p}, chainID, maxEvaluations)
		if err != nil {
			return exit(4, err)
		}
		return printJSON(cmd, result)
	}}
	optimize.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	optimize.Flags().StringVar(&policyFile, "policy", "", "policy YAML")
	optimize.Flags().StringVar(&chainID, "chain", "", "chain ID to optimize")
	optimize.Flags().IntVar(&maxEvaluations, "max-evaluations", 1000, "maximum deterministic candidate evaluations")
	_ = optimize.MarkFlagRequired("input")
	_ = optimize.MarkFlagRequired("chain")
	command.AddCommand(simulate, replay, optimize, maintenanceCommand(false), maintenanceCommand(true), batchCommand(), reviewRejoinCommand(), inspectRejoinCommand(), onlinePlanGet(), onlinePlanApprove())
	for _, verb := range []string{"inspect", "export", "diff", "explain"} {
		command.AddCommand(onlinePlanReview(verb))
	}
	return command
}
func loadSnapshot(input, policyFile string) (*model.ClusterSnapshot, artifact.Manifest, model.Policy, error) {
	snapshot, manifest, err := artifact.ReadSnapshot(input, artifact.DefaultLimits())
	if err != nil {
		return nil, manifest, model.Policy{}, exit(3, err)
	}
	p := model.DefaultPolicy(snapshot.ClusterID)
	if policyFile != "" {
		p, err = policy.LoadFile(policyFile)
		if err != nil {
			return nil, manifest, p, exit(2, err)
		}
	}
	return snapshot, manifest, p, nil
}

func loadGraph(input, policyFile string) (*model.ClusterSnapshot, artifact.Manifest, model.Policy, *graph.Graph, error) {
	snapshot, manifest, p, err := loadSnapshot(input, policyFile)
	if err != nil {
		return nil, manifest, p, nil, err
	}
	g, err := graph.Build(snapshot)
	return snapshot, manifest, p, g, exit(3, err)
}
func canonicalKind(value string) string {
	switch strings.ToLower(value) {
	case "ssd":
		return "SSD"
	case "node":
		return "Node"
	case "rack":
		return "Rack"
	case "networkdomain", "network-domain":
		return "NetworkDomain"
	default:
		return value
	}
}
func printJSON(cmd *cobra.Command, value any) error {
	encoder := json.NewEncoder(cmd.OutOrStdout())
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}
func hasCritical(findings []model.Finding) bool {
	for _, finding := range findings {
		if finding.Severity == "critical" {
			return true
		}
	}
	return false
}

func replayAnalysis(ctx context.Context, snapshot *model.ClusterSnapshot, manifest artifact.Manifest, analysisDir string) (*model.AnalysisBundle, artifact.Manifest, string, error) {
	expected, meta, err := artifact.ReadAnalysisWithManifest(analysisDir, artifact.DefaultLimits())
	if err != nil {
		return nil, meta, "", exit(3, err)
	}
	if expected.SnapshotHash != manifest.ContentHash || expected.ChainConfigVersion != manifest.ConfigVersion || expected.ClusterID != manifest.ClusterID || !expected.ObservedAt.Equal(snapshot.ObservedAt) || !expected.SnapshotCreatedAt.Equal(snapshot.CreatedAt) {
		return nil, meta, "", exit(3, fmt.Errorf("analysis references a different snapshot"))
	}
	actual, err := (simulator.Simulator{}).Simulate(ctx, snapshot, expected.Input)
	if err != nil {
		return nil, meta, "", exit(4, err)
	}
	expectedHash, err := model.CanonicalHash(expected)
	if err != nil {
		return nil, meta, "", exit(3, err)
	}
	actualHash, err := model.CanonicalHash(actual)
	if err != nil {
		return nil, meta, "", exit(4, err)
	}
	if expectedHash != actualHash {
		return nil, meta, "", exit(3, fmt.Errorf("replay hash mismatch: expected %s, got %s", expectedHash, actualHash))
	}
	return expected, meta, actualHash, nil
}
