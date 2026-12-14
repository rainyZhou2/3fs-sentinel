package cli

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/lab"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	strict "sigs.k8s.io/json"
)

type drillCriteria struct {
	PointToleranceNanos *int64   `json:"pointToleranceNanos,omitempty"`
	Version             string   `json:"version"`
	Release             string   `json:"release"`
	ID                  string   `json:"id"`
	Workload            string   `json:"workload"`
	MaxReadMAE          *float64 `json:"maxReadMAEBps"`
	MinHitRate          *float64 `json:"minRecoveryHitRate"`
}

func labelValid(s string) bool {
	return s != "" && len(s) <= 128 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n")
}

func (c drillCriteria) valid() bool {
	validVersion := c.Version == "v2" && c.PointToleranceNanos == nil || c.Version == "v3" && c.PointToleranceNanos != nil && *c.PointToleranceNanos >= 0
	return validVersion && labelValid(c.Release) && labelValid(c.ID) && labelValid(c.Workload) && c.MaxReadMAE != nil && *c.MaxReadMAE >= 0 && c.MinHitRate != nil && *c.MinHitRate >= 0 && *c.MinHitRate <= 1
}

func readCriteria(file string) (*drillCriteria, error) {
	raw, err := readInput(file, 65536, false)
	if err != nil {
		return nil, err
	}
	var c drillCriteria
	if issues, err := strict.UnmarshalStrict(raw, &c); err != nil || len(issues) > 0 || !c.valid() {
		return nil, fmt.Errorf("expected v2/v3 criteria with release, id, workload, nonnegative maxReadMAEBps, minRecoveryHitRate in [0,1] and nonnegative pointToleranceNanos for v3")
	}
	return &c, nil
}

func (m drillManifest) criteria(d drillCase) *drillCriteria {
	if m.Version == "v1" {
		return nil
	}
	return &drillCriteria{Version: m.Version, PointToleranceNanos: m.PointToleranceNanos, Release: m.Release, ID: d.ID, Workload: d.Workload, MaxReadMAE: m.MaxReadMAE, MinHitRate: m.MinHitRate}
}

func (d drillCase) validateEvidence(c *drillCriteria) error {
	if d.Receipt != "" && (c == nil || c.Version != "v3") {
		return fmt.Errorf("receipt requires v3")
	}
	if c == nil {
		if d.RecoveryHash != "" || d.Rejoined != "" || d.RejoinedHash != "" || d.TraceHash != "" {
			return fmt.Errorf("closure fields require v2 or v3")
		}
		return nil
	}
	if !c.valid() || d.Prediction == "" || d.Recovery == "" || d.Rejoined == "" || !artifact.ValidHash(d.RejoinedHash) || !artifact.ValidHash(d.RecoveryHash) || !artifact.ValidHash(d.TraceHash) {
		return fmt.Errorf("v2/v3 require predeclared criteria, prediction, pinned recovery, completion trace and rejoined snapshot")
	}
	return nil
}

func verifyStage(ctx context.Context, stage string, g *graph.Graph, p model.Policy, hash, release string) (time.Time, error) {
	s := g.Snapshot()
	report, err := lab.Inspect(ctx, g, p, hash, lab.Requirements{Release: release, RequireRecovery: stage == "recovery"}, s.CreatedAt)
	if err != nil {
		return time.Time{}, exit(4, err)
	}
	if !report.Passed {
		return time.Time{}, exit(4, fmt.Errorf("%s evidence incomplete: %s", stage, strings.Join(report.Reasons, ", ")))
	}
	if stage == "recovery" {
		return report.ValidUntil, nil
	}
	if len(s.Recoveries) != 0 {
		return time.Time{}, exit(4, fmt.Errorf("%s has outstanding recovery", stage))
	}
	for _, target := range s.Targets {
		if target.State != model.Serving {
			return time.Time{}, exit(4, fmt.Errorf("%s contains a non-serving target", stage))
		}
	}
	checks, err := simulator.Diagnose(ctx, g, p)
	if err != nil {
		return time.Time{}, exit(4, err)
	}
	for _, c := range checks {
		if c.Status != "Pass" && c.Status != "NotApplicable" {
			return time.Time{}, exit(4, fmt.Errorf("%s failed %s", stage, c.Dimension))
		}
	}
	return report.ValidUntil, nil
}

func (d drillCase) verifyClosure(ctx context.Context, before, recovering *graph.Graph, p model.Policy, result recoveryObservation, release string) (*graph.Graph, error) {
	if result.Hash != d.RecoveryHash || result.TraceHash != d.TraceHash {
		return nil, exit(3, fmt.Errorf("pinned recovery or trace differs from artifact"))
	}
	if _, err := verifyStage(ctx, "recovery", recovering, p, result.Hash, release); err != nil {
		return nil, err
	}
	s, m, _, g, err := loadGraph(d.Rejoined, "")
	if err != nil {
		return nil, err
	}
	if m.ContentHash != d.RejoinedHash {
		return nil, exit(3, fmt.Errorf("pinned rejoined snapshot differs from artifact"))
	}
	if s.CreatedAt.After(time.Now()) || !s.ObservedAt.After(recovering.Snapshot().CreatedAt) || !planner.EvidenceAfter(s, result.LastCompletion) || !before.SamePlacement(g) {
		return nil, exit(4, fmt.Errorf("expected same placement and a new observation strictly after recovery completion"))
	}
	if _, err = verifyStage(ctx, "rejoined", g, p, m.ContentHash, release); err != nil {
		return nil, err
	}
	return g, nil
}
