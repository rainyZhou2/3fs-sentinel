package cli

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/internal/lab"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
	strict "sigs.k8s.io/json"
)

type drillManifest struct {
	Release    string      `json:"release,omitempty"`
	Version    string      `json:"version"`
	MaxReadMAE *float64    `json:"maxReadMAEBps"`
	MinHitRate *float64    `json:"minRecoveryHitRate"`
	Cases      []drillCase `json:"cases"`
}
type drillCase struct {
	RecoveryHash string    `json:"recoveryHash,omitempty"`
	TraceHash    string    `json:"traceHash,omitempty"`
	Rejoined     string    `json:"rejoined,omitempty"`
	RejoinedHash string    `json:"rejoinedHash,omitempty"`
	ID           string    `json:"id"`
	Workload     string    `json:"workload"`
	Event        time.Time `json:"eventAt"`
	Baseline     string    `json:"baseline"`
	Analysis     string    `json:"analysis"`
	AnalysisHash string    `json:"analysisHash"`
	Observed     string    `json:"observed"`
	ObservedHash string    `json:"observedHash"`
	Recovery     string    `json:"recovery,omitempty"`
	Trace        string    `json:"trace,omitempty"`
	Prediction   string    `json:"prediction,omitempty"`
}

func readDrills(path string) (drillManifest, error) {
	var m drillManifest
	raw, err := readInput(path, 1<<20, false)
	if err != nil {
		return m, err
	}
	if issues, err := strict.UnmarshalStrict(raw, &m); err != nil || len(issues) > 0 || m.Version != "v1" && m.Version != "v2" || m.Version == "v1" && m.Release != "" || len(m.Cases) == 0 || len(m.Cases) > 64 || m.MaxReadMAE == nil || *m.MaxReadMAE < 0 || m.MinHitRate != nil && (*m.MinHitRate < 0 || *m.MinHitRate > 1) {
		return m, fmt.Errorf("expected v1/v2 manifest with 1..64 drills, non-negative maxReadMAEBps and optional minRecoveryHitRate in [0,1]")
	}
	ids := map[string]bool{}
	events := map[time.Time]bool{}
	for i := range m.Cases {
		d := &m.Cases[i]
		if !labelValid(d.ID) || !labelValid(d.Workload) || d.Event.IsZero() || d.Event.After(time.Now()) || ids[d.ID] || events[d.Event.UTC()] || !artifact.ValidHash(d.AnalysisHash) || !artifact.ValidHash(d.ObservedHash) || (d.Recovery == "") != (d.Trace == "") {
			return m, fmt.Errorf("invalid or repeated drill at index %d", i)
		}
		if err := d.validateEvidence(m.criteria(*d)); err != nil {
			return m, err
		}
		ids[d.ID] = true
		events[d.Event.UTC()] = true
		paths := []*string{&d.Baseline, &d.Analysis, &d.Observed}
		if d.Rejoined != "" {
			paths = append(paths, &d.Rejoined)
		}
		if d.Prediction != "" {
			paths = append(paths, &d.Prediction)
		}
		if d.Recovery != "" {
			paths = append(paths, &d.Recovery, &d.Trace)
		}
		for _, p := range paths {
			if strings.TrimSpace(*p) == "" || len(*p) > 4096 {
				return m, fmt.Errorf("invalid drill path")
			}
			if !filepath.IsAbs(*p) {
				*p = filepath.Join(filepath.Dir(path), *p)
			}
		}
	}
	return m, nil
}

func calibrateCommand(policy *string) *cobra.Command {
	var path string
	cmd := &cobra.Command{Use: "calibrate", Short: "Replay pinned predictions and score observed drills by fault and workload", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		m, err := readDrills(path)
		if err != nil {
			return exit(2, err)
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Minute)
		defer cancel()
		report := calibration.Report{EvidenceVersion: m.Version, Release: m.Release, Version: simulator.Version, MaxReadMAE: *m.MaxReadMAE, MinHitRate: m.MinHitRate}
		seen := map[string]bool{}
		for _, d := range m.Cases {
			if err := ctx.Err(); err != nil {
				return exit(4, err)
			}
			trial, cluster, hash, err := scoreDrill(ctx, d, *policy, m.criteria(d))
			if err != nil {
				return err
			}
			if len(report.Trials) > 0 && (cluster != report.Cluster || hash != report.PolicyHash) {
				return exit(4, fmt.Errorf("drills must use the same cluster and policy"))
			}
			report.Cluster, report.PolicyHash = cluster, hash
			hashes := []string{trial.BaselineHash, trial.ObservedHash}
			if trial.Recovery != nil {
				hashes = append(hashes, trial.Recovery.Hash)
			}
			if trial.RejoinedHash != "" {
				hashes = append(hashes, trial.RejoinedHash)
			}
			for _, digest := range hashes {
				if seen[digest] {
					return exit(4, fmt.Errorf("snapshot reused across drill observations"))
				}
				seen[digest] = true
			}
			report.Trials = append(report.Trials, trial)
		}
		report.Summarize()
		if err := printJSON(cmd, report); err != nil {
			return err
		}
		if !report.Passed {
			return exit(10, fmt.Errorf("insufficient evidence or calibration thresholds not met"))
		}
		return nil
	}}
	cmd.Flags().StringVar(&path, "manifest", "", "v1 or v2 JSON with evidence paths and acceptance thresholds")
	_ = cmd.MarkFlagRequired("manifest")
	return cmd
}

func scoreDrill(ctx context.Context, d drillCase, policy string, criteria *drillCriteria) (calibration.Trial, string, string, error) {
	t := calibration.Trial{ID: d.ID, Workload: d.Workload, EventAt: d.Event, AnalysisHash: d.AnalysisHash, ObservedHash: d.ObservedHash}
	s, m, p, g, err := loadGraph(d.Baseline, policy)
	if err != nil {
		return t, "", "", err
	}
	t.BaselineHash = m.ContentHash
	analysis, am, _, err := replayAnalysis(ctx, s, m, d.Analysis)
	if err != nil {
		return t, "", "", err
	}
	if am.ContentHash != d.AnalysisHash {
		return t, "", "", exit(3, fmt.Errorf("pinned analysis differs from artifact"))
	}
	h, err := model.CanonicalHash(p)
	if err != nil {
		return t, "", "", exit(2, err)
	}
	if h != analysis.PolicyHash || len(analysis.Input.Actions) != 1 || analysis.Candidate.Redirection == nil {
		return t, "", "", exit(4, fmt.Errorf("expected one forecast with matching policy"))
	}
	a := analysis.Input.Actions[0]
	switch a.Type {
	case model.FailNode, model.FailSSD, model.FailRack, model.FailNetworkDomain, model.EvaluateMaintenance:
		t.Kind, t.Resource = a.Type, a.ResourceID
	default:
		return t, "", "", exit(4, fmt.Errorf("unsupported drill action"))
	}
	if d.Prediction != "" {
		raw, err := readInput(d.Prediction, 65536, false)
		if err != nil {
			return t, "", "", exit(2, err)
		}
		var rec forecast
		version := "v1"
		if criteria != nil {
			version = "v2"
		}
		if issues, err := strict.UnmarshalStrict(raw, &rec); err != nil || len(issues) != 0 || rec.Version != version || !reflect.DeepEqual(rec.Criteria, criteria) || rec.Action.Validate() != nil || rec.BaselineHash != m.ContentHash || rec.AnalysisHash != am.ContentHash || rec.PolicyHash != h || rec.Cluster != s.ClusterID || rec.SimulatorVersion != analysis.SimulatorVersion || rec.Action.Type != a.Type || rec.Action.ResourceID != a.ResourceID || rec.Feasible != analysis.FeasibleByModel {
			return t, "", "", exit(3, fmt.Errorf("prediction record differs from replay"))
		}
		if rec.PreparedAt.Before(s.CreatedAt) || !rec.PreparedAt.Before(d.Event) || !rec.ValidUntil.Equal(planner.ValidUntil(s, p)) || !d.Event.Before(rec.ValidUntil) {
			return t, "", "", exit(4, fmt.Errorf("event outside recorded prediction interval"))
		}
		if criteria != nil {
			if !rec.Feasible {
				return t, "", "", exit(4, fmt.Errorf("forecast failed guardrails"))
			}
			if err := verifyStage(ctx, "baseline", g, p, m.ContentHash, criteria.Release); err != nil {
				return t, "", "", err
			}
		}
		t.PreparedAt = &rec.PreparedAt
	}
	post, n, _, observed, err := loadGraph(d.Observed, "")
	if err != nil {
		return t, "", "", err
	}
	if n.ContentHash != d.ObservedHash {
		return t, "", "", exit(3, fmt.Errorf("pinned observation differs from artifact"))
	}
	if post.CreatedAt.After(time.Now()) {
		return t, "", "", exit(4, fmt.Errorf("future drill observation"))
	}
	if criteria != nil {
		if err := lab.CheckFaultTraffic(ctx, observed, p); err != nil {
			return t, "", "", exit(4, fmt.Errorf("post-event counters: %w", err))
		}
	}
	prediction := analysis.Candidate.Redirection
	t.Comparison, err = calibration.CompareProjection(ctx, g, observed, p, *prediction, d.Event)
	if err != nil {
		return t, "", "", exit(4, err)
	}
	if d.Recovery != "" {
		during, meta, _, rg, err := loadGraph(d.Recovery, "")
		if err != nil {
			return t, "", "", err
		}
		if !g.SamePlacement(rg) || !during.ObservedAt.After(post.CreatedAt) || len(during.Recoveries) == 0 {
			return t, "", "", exit(4, fmt.Errorf("expected subsequent recovery of the same cluster and configuration"))
		}
		for _, task := range during.Recoveries {
			if !slices.Contains(prediction.Blast.FailedTargetIDs, task.DestinationTargetID) {
				return t, "", "", exit(4, fmt.Errorf("recovery unrelated to predicted failure"))
			}
		}
		result, err := evaluateRecovery(ctx, d.Trace, rg, meta, p)
		if err != nil {
			return t, "", "", err
		}
		if criteria != nil {
			if err := d.verifyClosure(ctx, g, rg, p, result, criteria.Release); err != nil {
				return t, "", "", err
			}
			t.RejoinedHash = d.RejoinedHash
		}
		t.Recovery = &calibration.RecoveryScore{Hash: result.Hash, TraceHash: result.TraceHash, Tasks: result.Tasks, Compared: result.Compared, Within: result.Within}
	}
	return t, s.ClusterID, h, nil
}
