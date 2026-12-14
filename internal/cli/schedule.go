package cli

import (
	"context"
	"fmt"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/spf13/cobra"
)

func maintenanceCommand(verify bool) *cobra.Command {
	var input, policy, after string
	r := maintenance.Request{MaxBatch: 1, MaxEvaluations: 128}
	cmd := &cobra.Command{Use: "schedule", Short: "Evaluate bounded maintenance batches against one offline baseline", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		s, m, p, g, err := loadGraph(input, policy)
		if err != nil {
			return err
		}
		if err := r.Validate(g); err != nil {
			return exit(2, err)
		}
		if !verify && (r.RoleLimit == 0 || r.MaxRoleChains == 0) {
			return exit(2, fmt.Errorf("role limit and role screening budget must be positive"))
		}
		in, err := maintenance.Baseline(s, m.ContentHash, p, s.CreatedAt)
		if err != nil {
			return exit(4, err)
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 5*time.Minute)
		defer cancel()
		if verify {
			_, n, _, post, err := loadGraph(after, "")
			if err != nil {
				return err
			}
			v, err := maintenance.Verify(ctx, g, post, in, n.ContentHash, r.Nodes, time.Now())
			if err != nil {
				return exit(4, err)
			}
			if !time.Now().Before(v.ValidUntil) {
				return exit(4, fmt.Errorf("rejoin evidence expired during verification"))
			}
			if err := printJSON(cmd, v); err != nil {
				return err
			}
			if !v.Rejoined {
				return exit(10, fmt.Errorf("rejoin not confirmed"))
			}
			return nil
		}
		schedule, err := maintenance.Build(ctx, g, in, r)
		if err != nil {
			return exit(4, err)
		}
		if err := printJSON(cmd, schedule); err != nil {
			return err
		}
		if !schedule.Complete {
			return exit(10, fmt.Errorf("blocked or incomplete maintenance schedule"))
		}
		return nil
	}}
	cmd.Flags().StringVar(&input, "input", "", "baseline snapshot")
	cmd.Flags().StringVar(&policy, "policy", "", "policy YAML")
	cmd.Flags().StringArrayVar(&r.Nodes, "node", nil, "maintenance node ID (repeatable)")
	_ = cmd.MarkFlagRequired("input")
	_ = cmd.MarkFlagRequired("node")
	if verify {
		cmd.Use = "verify-rejoin"
		cmd.Short = "Check an observed return to service and re-evaluate policy"
		cmd.Flags().StringVar(&after, "after", "", "fresh snapshot after rejoin")
		_ = cmd.MarkFlagRequired("after")
	} else {
		cmd.Flags().StringVar(&r.Secondary, "secondary-node", "", "also test the concurrent loss of this node")
		cmd.Flags().IntVar(&r.MaxBatch, "max-batch", r.MaxBatch, "maximum simultaneous maintenance nodes")
		cmd.Flags().IntVar(&r.MaxEvaluations, "max-evaluations", r.MaxEvaluations, "simulation budget including stress and alternatives")
		cmd.Flags().IntVar(&r.MaxRoleChains, "max-role-chains", maintenance.DefaultRoleBudget, "role conflicts to screen across all nodes (1..8192)")
		cmd.Flags().IntVar(&r.RoleOffset, "role-offset", 0, "zero-based role conflict offset per blocked node")
		cmd.Flags().IntVar(&r.RoleLimit, "role-limit", maintenance.DefaultRoleLimit, "role conflicts per blocked node to show (1..128)")
	}
	return cmd
}
