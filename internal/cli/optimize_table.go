package cli

import (
	"fmt"
	"github.com/spf13/cobra"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/optimizer"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
)

func optimizeTableCommand() *cobra.Command {
	var input, policy, version string
	var limit int
	cmd := &cobra.Command{Use: "optimize-table <table-id>", Short: "Evaluate read-only chain exchanges and replacements", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		s, manifest, p, _, err := loadGraph(input, policy)
		if err != nil {
			return err
		}
		found := false
		for _, table := range s.ChainTables {
			if table.ID == args[0] && table.Version == version {
				found = true
				break
			}
		}
		if !found || limit < 1 || limit > optimizer.MaxEvaluationLimit {
			return exit(2, fmt.Errorf("invalid table, version or evaluation limit"))
		}
		hash, err := model.CanonicalHash(p)
		if err != nil {
			return exit(2, err)
		}
		in := model.SimulationInput{Policy: p, PolicyHash: hash, SimulatorVersion: simulator.Version, SnapshotHash: manifest.ContentHash, ChainConfigVersion: s.ConfigVersion}
		result, err := (optimizer.Optimizer{}).OptimizeTable(cmd.Context(), s, in, args[0], version, limit)
		if err != nil {
			return exit(4, err)
		}
		return printJSON(cmd, result)
	}}
	cmd.Flags().StringVar(&input, "input", "", "snapshot artifact directory")
	cmd.Flags().StringVar(&policy, "policy", "", "policy YAML")
	cmd.Flags().StringVar(&version, "version", "", "exact chain table version")
	cmd.Flags().IntVar(&limit, "max-evaluations", 1000, "maximum deterministic candidate evaluations")
	_ = cmd.MarkFlagRequired("input")
	_ = cmd.MarkFlagRequired("version")
	return cmd
}
