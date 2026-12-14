package cli

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/recovery"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
	strict "sigs.k8s.io/json"
)

func labCommand() *cobra.Command {
	var input, policy, observed, event, trace string
	root := &cobra.Command{Use: "lab", Short: "Record forecasts and compare isolated drill observations"}

	root.PersistentFlags().StringVar(&policy, "policy", "", "policy YAML used for the prediction")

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
		_, m, p, g, err := loadGraph(input, policy)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
		defer cancel()
		report, err := evaluateRecovery(ctx, trace, g, m, p, nil)
		if err != nil {
			return err
		}
		if err := printJSON(cmd, report); err != nil {
			return err
		}
		if report.Compared != report.Tasks || report.Compared == 0 || report.Within != report.Intervals {
			return exit(10, fmt.Errorf("missing outcome or recovery outside predicted interval"))
		}
		return nil
	}}
	measure.Flags().StringVar(&trace, "trace", "", "versioned recovery completion JSON")
	_ = measure.MarkFlagRequired("trace")
	for _, c := range []*cobra.Command{compare, measure} {
		c.Flags().StringVar(&input, "input", "", "baseline snapshot")
		_ = c.MarkFlagRequired("input")
	}
	root.AddCommand(compare, measure, permissionsCommand(), verifyLabCommand(&policy), prepareCommand(&policy), receiptCommand(&policy), calibrateCommand(&policy))
	return root
}

type recoveryObservation struct {
	completed map[string]time.Time
	calibration.RecoveryScore
	LastCompletion time.Time              `json:"lastCompletion"`
	Elapsed        map[string]float64     `json:"elapsedSeconds"`
	Estimates      []model.RecoveryResult `json:"estimates"`
}

func evaluateRecovery(ctx context.Context, trace string, g *graph.Graph, m artifact.Manifest, p model.Policy, toleranceNanos *int64) (recoveryObservation, error) {
	s := g.Snapshot()
	raw, err := readInput(trace, 1<<20, false)
	if err != nil {
		return recoveryObservation{}, exit(2, err)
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
		return recoveryObservation{}, exit(2, fmt.Errorf("invalid trace or snapshot binding"))
	}
	if !m.Complete || s.ConfigChangedDuringCapture || s.Stale(s.CreatedAt) || !s.CreatedAt.Before(planner.ValidUntil(s, p)) || s.CreatedAt.After(time.Now()) || len(s.MissingData) > 0 {
		return recoveryObservation{}, exit(4, fmt.Errorf("incomplete recovery snapshot"))
	}

	estimates, err := (recovery.Analyzer{}).Analyze(ctx, g, p, s.Recoveries)
	if err != nil {
		return recoveryObservation{}, exit(4, err)
	}
	samples := map[string]time.Time{}
	for _, t := range s.Recoveries {
		samples[t.ID] = time.Time{}
		if t.Evidence != nil {
			samples[t.ID] = t.Evidence.ObservedAt
		}
	}
	durations := map[string]float64{}
	completed := map[string]time.Time{}
	var latest time.Time
	for _, c := range v.Completed {
		sampled, exists := samples[c.ID]
		_, dup := durations[c.ID]
		if !exists || dup || !sampled.IsZero() && !sampled.Equal(c.Sample) || c.Sample.Before(s.ObservedAt) || c.Sample.After(s.CreatedAt) || !c.End.After(c.Sample) || c.End.After(time.Now()) {
			return recoveryObservation{}, exit(2, fmt.Errorf("unknown or repeated task, invalid observation interval"))
		}
		if c.End.After(latest) {
			latest = c.End
		}
		elapsed := c.End.Sub(c.Sample)
		if !c.Sample.Add(elapsed).Equal(c.End) {
			return recoveryObservation{}, exit(2, fmt.Errorf("completion duration outside time range"))
		}
		durations[c.ID] = elapsed.Seconds()
		completed[c.ID] = c.End
	}
	score := calibration.ScoreRecovery(estimates, durations, toleranceNanos)
	score.TraceHash = fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
	score.Hash = m.ContentHash
	return recoveryObservation{completed: completed, RecoveryScore: score, LastCompletion: latest, Elapsed: durations, Estimates: estimates}, nil
}
