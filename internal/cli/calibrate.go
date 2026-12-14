package cli

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/internal/lab"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
	strict "sigs.k8s.io/json"
)

type drillManifest struct {
	PointToleranceNanos *int64      `json:"pointToleranceNanos,omitempty"`
	Release             string      `json:"release,omitempty"`
	Version             string      `json:"version"`
	MaxReadMAE          *float64    `json:"maxReadMAEBps"`
	MinHitRate          *float64    `json:"minRecoveryHitRate"`
	Cases               []drillCase `json:"cases"`
}
type drillCase struct {
	Receipt      string    `json:"receipt,omitempty"`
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
	if issues, err := strict.UnmarshalStrict(raw, &m); err != nil || len(issues) > 0 || m.Version != "v1" && m.Version != "v2" && m.Version != "v3" || m.Version == "v1" && (m.Release != "" || m.PointToleranceNanos != nil) || len(m.Cases) == 0 || len(m.Cases) > 64 || m.MaxReadMAE == nil || *m.MaxReadMAE < 0 || m.MinHitRate != nil && (*m.MinHitRate < 0 || *m.MinHitRate > 1) {
		return m, fmt.Errorf("expected v1/v2/v3 manifest with 1..64 drills, non-negative maxReadMAEBps and optional minRecoveryHitRate in [0,1]")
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
		if d.Receipt != "" {
			paths = append(paths, &d.Receipt)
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

type drillScoring struct {
	key       ed25519.PublicKey
	backtest  bool
	tolerance *int64
}

func calibrateCommand(policy *string) *cobra.Command {
	var path, keyFile string
	var backtest bool
	cmd := &cobra.Command{Use: "calibrate", Short: "Replay pinned predictions and score observed drills by fault and workload", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		m, err := readDrills(path)
		if err != nil {
			return exit(2, err)
		}
		run := drillScoring{backtest: backtest, tolerance: m.PointToleranceNanos}
		if cmd.Flags().Changed("receipt-key") {
			if m.Version != "v3" {
				return exit(2, fmt.Errorf("--receipt-key requires a v3 manifest"))
			}
			run.key, err = readReceiptKey(keyFile)
			if err != nil {
				return exit(2, err)
			}
		}
		if m.Version != "v3" && m.MinHitRate != nil {
			// Legacy thresholds compared equal bounds exactly.
			run.tolerance = new(int64)
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Minute)
		defer cancel()
		report := calibration.Report{BacktestOnly: backtest, PointToleranceNanos: run.tolerance, EvidenceVersion: m.Version, Release: m.Release, Version: simulator.Version, MaxReadMAE: *m.MaxReadMAE, MinHitRate: m.MinHitRate}
		seen := map[string]bool{}
		for _, d := range m.Cases {
			if err := ctx.Err(); err != nil {
				return exit(4, err)
			}
			trial, cluster, hash, err := run.scoreDrill(ctx, d, *policy, m.criteria(d))
			if err != nil {
				return err
			}
			if len(report.Trials) > 0 && (cluster != report.Cluster || hash != report.PolicyHash) {
				return exit(4, fmt.Errorf("drills must use the same cluster and policy"))
			}
			report.Cluster, report.PolicyHash = cluster, hash
			if m.Version == "v3" {
				// Across v3 trials this is an auditable exclusion, even for identical files.
				clear(seen)
			}
			for _, digest := range trial.SnapshotHashes() {
				if digest == "" {
					continue
				}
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
		if backtest {
			return exit(10, fmt.Errorf("historical backtest is ineligible for acceptance"))
		}
		if m.Version == "v3" && !report.PrecommitVerified {
			return exit(10, fmt.Errorf("missing independent precommit receipt or trusted public key"))
		}
		if !report.Passed {
			return exit(10, fmt.Errorf("insufficient evidence or calibration thresholds not met"))
		}
		return nil
	}}
	cmd.Flags().StringVar(&keyFile, "receipt-key", "", "trusted auditor Ed25519 public key in PKIX PEM format")
	cmd.Flags().BoolVar(&backtest, "backtest", false, "include blocked historical forecasts for analysis only, never pass acceptance")
	cmd.Flags().StringVar(&path, "manifest", "", "v1, v2 or v3 JSON with evidence paths and acceptance thresholds")
	_ = cmd.MarkFlagRequired("manifest")
	return cmd
}

func (run drillScoring) scoreDrill(ctx context.Context, d drillCase, policy string, criteria *drillCriteria) (calibration.Trial, string, string, error) {
	t := calibration.Trial{ID: d.ID, Workload: d.Workload, EventAt: d.Event, AnalysisHash: d.AnalysisHash, ObservedHash: d.ObservedHash}
	s, m, p, g, err := loadGraph(d.Baseline, policy)
	if err != nil {
		return t, "", "", err
	}
	t.BaselineHash = m.ContentHash
	t.Topology, t.Config = s.Capabilities.TopologyFingerprint, s.ConfigVersion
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
	t.Blocked = !analysis.FeasibleByModel
	if t.Blocked {
		for _, check := range analysis.Checks {
			if check.Status != "Pass" && check.Status != "NotApplicable" {
				t.BlockedReasons = append(t.BlockedReasons, check.Reasons...)
			}
		}
	}
	t.ReceiptStatus = "LegacyUnverified"
	if d.Prediction != "" {
		rec, digest, err := verifyPrediction(ctx, d.Prediction, criteria, g, p, analysis, am.ContentHash)
		if err != nil {
			return t, "", "", err
		}
		if !rec.PreparedAt.Before(d.Event) || !d.Event.Before(rec.ValidUntil) {
			return t, "", "", exit(4, fmt.Errorf("event outside recorded prediction interval"))
		}
		t.PreparedAt = &rec.PreparedAt
		if rec.Version == "v3" {
			switch {
			case d.Receipt == "":
				t.ReceiptStatus = "MissingReceipt"
			case len(run.key) == 0:
				t.ReceiptStatus = "MissingTrustRoot"
			default:
				signed, err := verifyReceipt(d.Receipt, digest, run.key, rec.PreparedAt, d.Event)
				if err != nil {
					return t, "", "", err
				}
				t.ReceiptIssuedAt, t.ReceiptKeyHash = &signed.IssuedAt, signed.KeyHash
				t.PrecommitVerified, t.ReceiptStatus = true, "Verified"
			}
		}
	}
	if t.Blocked && !run.backtest {
		return t, "", "", exit(4, fmt.Errorf("forecast failed guardrails (use --backtest only for historical events)"))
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
	if err := t.BindQuality(ctx, g, observed); err != nil {
		return t, "", "", exit(4, err)
	}
	prediction := analysis.Candidate.Redirection
	compare := calibration.CompareProjection
	if criteria == nil {
		compare = calibration.CompareLegacyProjection
	}
	t.Comparison, err = compare(ctx, g, observed, p, *prediction, d.Event)
	if err != nil {
		return t, "", "", exit(4, err)
	}
	if criteria != nil {
		if post.Capabilities.Release != criteria.Release {
			return t, "", "", exit(4, fmt.Errorf("post-event release mismatch"))
		}
		if err := lab.CheckFaultTraffic(ctx, observed, p); err != nil {
			if ctx.Err() != nil {
				return t, "", "", exit(4, ctx.Err())
			}
			t.Comparison.Limitations = append(t.Comparison.Limitations, "post-event counters: "+err.Error())
			for i := range t.Comparison.Models {
				t.Comparison.Models[i].Compared = 0
				t.Comparison.Models[i].MAE = nil
			}
		}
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
		result, err := evaluateRecovery(ctx, d.Trace, rg, meta, p, run.tolerance)
		if err != nil {
			return t, "", "", err
		}
		if criteria != nil {
			rejoined, err := d.verifyClosure(ctx, g, rg, p, result, criteria.Release)
			if err != nil {
				return t, "", "", err
			}
			t.RejoinedHash = d.RejoinedHash
			if criteria.Version == "v3" {
				t.BindObservations(prediction.Blast.FailedTargetIDs, observed, rejoined, during.Recoveries, result.completed)
			}
		}
		t.Recovery = &result.RecoveryScore
	}
	return t, s.ClusterID, h, nil
}
