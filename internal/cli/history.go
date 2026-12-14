package cli

import (
	"encoding/json"
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/history"
	"github.com/spf13/cobra"
)

func timelineCommand() *cobra.Command {
	var inputs []string
	var policy string
	c := &cobra.Command{Use: "timeline", Short: "Stream a JSONL timeline from ordered snapshots", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		if len(inputs) < 1 || len(inputs) > 256 {
			return exit(2, fmt.Errorf("supply 1 to 256 snapshot directories"))
		}
		var timeline history.Timeline
		for _, path := range inputs {
			if err := cmd.Context().Err(); err != nil {
				return err
			}
			s, m, p, g, err := loadGraph(path, policy)
			if err != nil {
				return err
			}
			result, err := (analyzer.Runner{}).Run(cmd.Context(), g, p, nil)
			if err != nil {
				return exit(4, err)
			}
			frame, err := timeline.Observe(s, m.ContentHash, result)
			if err != nil {
				return exit(2, err)
			}
			if err := json.NewEncoder(cmd.OutOrStdout()).Encode(frame); err != nil {
				return err
			}
		}
		return nil
	}}
	c.Flags().StringArrayVar(&inputs, "input", nil, "snapshot directory, repeat oldest first")
	c.Flags().StringVar(&policy, "policy", "", "policy YAML")
	return c
}
