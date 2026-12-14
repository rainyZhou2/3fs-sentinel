package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/history"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
)

func historyCommand() *cobra.Command {
	var inputs []string
	var policyFile string
	var opts history.Options
	cmd := &cobra.Command{Use: "history", Short: "Recompute ordered observations and workload exposure under one policy", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		if err := opts.Validate(); err != nil {
			return exit(2, err)
		}
		if len(inputs) < 1 || len(inputs) > history.MaxObservations || opts.Limit == 0 {
			return exit(2, fmt.Errorf("expected 1..%d snapshots and a positive workload limit", history.MaxObservations))
		}
		p, err := policy.LoadFile(policyFile)
		if err != nil {
			return exit(2, err)
		}
		if opts.ClusterID == "" {
			opts.ClusterID = p.ClusterRef
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 5*time.Minute)
		defer cancel()
		report, err := history.Query(ctx, p, opts, len(inputs), func(ctx context.Context, i int) (*graph.Graph, string, error) {
			g, hash, err := loadObservation(ctx, inputs[i])
			return g, hash, exit(3, err)
		})
		if err != nil {
			var input *ExitError
			if errors.As(err, &input) {
				return exit(input.Code, err)
			}
			return exit(4, err)
		}
		return printJSON(cmd, report)
	}}
	f := cmd.Flags()
	f.StringArrayVar(&inputs, "input", nil, "verified snapshot directory, repeat oldest first")
	f.StringVar(&policyFile, "policy", "", "one explicit policy YAML for all observations")
	f.StringVar(&opts.ClusterID, "cluster-id", "", "expected snapshot cluster ID when different from the policy cluster reference")
	f.StringVar(&opts.NodeID, "node", "", "project workload exposure to a node outage")
	f.StringVar(&opts.WorkloadID, "workload", "", "exact workload ID")
	f.BoolVar(&opts.AffectedOnly, "affected-only", false, "show only mapped workloads exposed to --node")
	f.IntVar(&opts.Offset, "offset", 0, "zero-based offset for jobs and device differences within each observation")
	f.IntVar(&opts.Limit, "limit", 20, "page size for jobs and device differences per observation (1..100)")
	_ = cmd.MarkFlagRequired("policy")
	_ = cmd.MarkFlagRequired("input")
	return cmd
}

func loadObservation(ctx context.Context, path string) (*graph.Graph, string, error) {
	limits := artifact.DefaultLimits()
	limits.MaxSectionBytes = 256 << 20
	limits.MaxRows = 1_000_000
	m, err := artifact.ReadManifest(path, limits)
	if err != nil {
		return nil, "", err
	}
	bytes, rows := limits.MaxSectionBytes, limits.MaxRows
	for _, s := range m.Sections {
		if s.Bytes > bytes || s.Rows > rows {
			return nil, "", fmt.Errorf("history snapshot exceeds 256 MiB or one million rows")
		}
		bytes -= s.Bytes
		rows -= s.Rows
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	s, verified, err := artifact.ReadSnapshot(path, limits)
	if err != nil {
		return nil, "", err
	}
	if m.ContentHash != verified.ContentHash {
		return nil, "", fmt.Errorf("snapshot changed after manifest check")
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	g, err := graph.Build(s)
	return g, verified.ContentHash, err
}
