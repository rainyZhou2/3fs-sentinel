package cli

import (
	"context"
	"fmt"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/spf13/cobra"
	strict "sigs.k8s.io/json"
)

func labCommand() *cobra.Command {
	var input, policy, observed, event, trace string
	root := &cobra.Command{Use: "lab", Short: "Compare isolated drill observations with predictions, offline"}
	root.PersistentFlags().StringVar(&input, "input", "", "baseline snapshot")
	root.PersistentFlags().StringVar(&policy, "policy", "", "policy YAML used for the prediction")
	_ = root.MarkPersistentFlagRequired("input")
	compare := &cobra.Command{Use: "compare <Node|SSD|Rack|NetworkDomain> <id>", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
		at, err := time.Parse(time.RFC3339Nano, event)
		if err != nil || at.After(time.Now()) {
			return exit(2, fmt.Errorf("expected past RFC3339 event time"))
		}
		_, m, p, before, err := loadGraph(input, policy)
		if err != nil {
			return err
		}
		_, n, _, after, err := loadGraph(observed, "")
		if err != nil {
			return err
		}
		if n.CreatedAt.After(time.Now()) {
			return exit(4, fmt.Errorf("future observation"))
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
		defer cancel()
		r, err := calibration.Compare(ctx, before, after, p, canonicalKind(args[0]), args[1], at)
		if err != nil {
			return exit(4, err)
		}
		if err := printJSON(cmd, map[string]any{"baselineHash": m.ContentHash, "observedHash": n.ContentHash, "eventAt": at, "comparison": r}); err != nil {
			return err
		}
		if len(r.Limitations) > 0 {
			return exit(10, fmt.Errorf("incomplete or confounded comparison"))
		}
		return nil
	}}
	compare.Flags().StringVar(&observed, "observed", "", "post-event snapshot")
	compare.Flags().StringVar(&event, "event-at", "", "RFC3339 event time")
	_ = compare.MarkFlagRequired("observed")
	_ = compare.MarkFlagRequired("event-at")
	measure := &cobra.Command{Use: "recovery", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		s, m, p, g, err := loadGraph(input, policy)
		if err != nil {
			return err
		}
		raw, err := readInput(trace, 1<<20, false)
		if err != nil {
			return exit(2, err)
		}
		var v struct {
			Version   string `json:"version"`
			Hash      string `json:"snapshotHash"`
			Completed []struct {
				ID     string    `json:"taskId"`
				Sample time.Time `json:"sampledAt"`
				End    time.Time `json:"completedAt"`
			} `json:"completed"`
		}
		if issues, err := strict.UnmarshalStrict(raw, &v); err != nil || len(issues) > 0 || v.Version != "v1" || v.Hash != m.ContentHash || len(v.Completed) == 0 || len(v.Completed) > 1024 {
			return exit(2, fmt.Errorf("invalid trace or snapshot binding"))
		}
		if !m.Complete || s.ConfigChangedDuringCapture || s.Stale(s.CreatedAt) || s.CreatedAt.After(time.Now()) || len(s.MissingData) > 0 {
			return exit(4, fmt.Errorf("incomplete recovery snapshot"))
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
		defer cancel()
		estimates, err := (recovery.Analyzer{}).Analyze(ctx, g, p, s.Recoveries)
		if err != nil {
			return exit(4, err)
		}
		samples := map[string]time.Time{}
		for _, t := range s.Recoveries {
			samples[t.ID] = time.Time{}
			if t.Evidence != nil {
				samples[t.ID] = t.Evidence.ObservedAt
			}
		}
		durations := map[string]float64{}
		for _, c := range v.Completed {
			sampled, exists := samples[c.ID]
			_, dup := durations[c.ID]
			if !exists || dup || !sampled.IsZero() && !sampled.Equal(c.Sample) || c.Sample.Before(s.ObservedAt) || c.Sample.After(s.CreatedAt) || !c.End.After(c.Sample) || c.End.After(time.Now()) {
				return exit(2, fmt.Errorf("unknown or repeated task, invalid observation interval"))
			}
			durations[c.ID] = c.End.Sub(c.Sample).Seconds()
		}
		compared, within := 0, 0
		for _, e := range estimates {
			elapsed, ok := durations[e.TaskID]
			if !ok || !e.RecoverySeconds.Known {
				continue
			}
			compared++
			if elapsed >= e.RecoverySeconds.Lower && elapsed <= e.RecoverySeconds.Upper {
				within++
			}
		}
		if err := printJSON(cmd, map[string]any{"snapshotHash": m.ContentHash, "tasks": len(estimates), "compared": compared, "withinInterval": within, "elapsedSeconds": durations, "estimates": estimates}); err != nil {
			return err
		}
		if within != len(estimates) || compared == 0 {
			return exit(10, fmt.Errorf("missing outcome or recovery outside predicted interval"))
		}
		return nil
	}}
	measure.Flags().StringVar(&trace, "trace", "", "versioned recovery completion JSON")
	_ = measure.MarkFlagRequired("trace")
	root.AddCommand(compare, measure, permissionsCommand())
	return root
}
