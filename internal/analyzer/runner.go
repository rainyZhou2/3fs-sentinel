package analyzer

import (
	"context"
	"fmt"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/blastradius"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/chainrisk"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/metadata"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/redirection"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/workload"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Runner struct{}

func (r Runner) Run(ctx context.Context, g *graph.Graph, policy model.Policy, blast *model.BlastRadius) (model.AnalysisResult, error) {
	result, err := r.ObserveTopology(ctx, g, policy)
	if err != nil {
		return model.AnalysisResult{}, err
	}
	return project(ctx, g, policy, blast, result)
}

func (Runner) ObserveTopology(ctx context.Context, g *graph.Graph, policy model.Policy) (model.AnalysisResult, error) {
	findings, err := (chainrisk.Analyzer{}).Analyze(ctx, g, policy)
	if err != nil {
		return model.AnalysisResult{}, err
	}
	metadataFindings, err := (metadata.Analyzer{}).Analyze(ctx, g.Snapshot())
	if err != nil {
		return model.AnalysisResult{}, err
	}
	findings = append(findings, metadataFindings...)
	sort.Slice(findings, func(i, j int) bool { return findings[i].ID < findings[j].ID })
	return model.AnalysisResult{Findings: findings}, nil
}

func project(ctx context.Context, g *graph.Graph, policy model.Policy, blast *model.BlastRadius, result model.AnalysisResult) (model.AnalysisResult, error) {
	projection, recovered, err := (redirection.Analyzer{}).Project(ctx, g, policy, blast)
	if err != nil {
		return model.AnalysisResult{}, err
	}
	if blast != nil {
		result.Blast = blast
		result.Redirection = &projection
	} else {
		result.Loads = projection.Models[0].Loads
	}
	for _, scenario := range projection.Models {
		for _, load := range scenario.Loads {
			if !load.Hotspot {
				continue
			}
			reason := "ReadHotspotRisk"
			metric, _ := g.MetricsForTarget(load.TargetID)
			if load.ProjectedWriteBPS.Upper / *metric.SafeWriteBPS > policy.Guardrails.MaxProjectedTargetUtilization {
				reason = "WriteHotspotRisk"
			}
			result.Findings = append(result.Findings, model.Finding{ID: "traffic:" + reason + ":" + scenario.Model + ":" + load.TargetID, Reason: reason, Severity: "critical", ResourceKind: "Target", ResourceID: load.TargetID, Summary: "projected target utilization exceeds policy", Evidence: []model.EvidenceLevel{model.MetricEstimated}})
		}
	}
	result.Recovery = recovered
	for _, estimate := range result.Recovery {
		if !estimate.RecoverySeconds.Known {
			result.Findings = append(result.Findings, model.Finding{ID: "recovery:RecoveryBandwidthRisk:" + estimate.TaskID, Reason: "RecoveryBandwidthRisk", Severity: "warning", ResourceKind: "RecoveryTask", ResourceID: estimate.TaskID, Summary: "recovery time or bandwidth is unknown", Evidence: []model.EvidenceLevel{model.MetricEstimated}, Limitations: estimate.Limitations})
		}
	}
	result.Workload, err = (workload.Analyzer{}).Analyze(ctx, g.Snapshot(), result.Findings)
	if err != nil {
		return model.AnalysisResult{}, err
	}
	sort.Slice(result.Findings, func(i, j int) bool { return result.Findings[i].ID < result.Findings[j].ID })
	seen := map[string]struct{}{}
	riskChains := map[string]struct{}{}
	for _, finding := range result.Findings {
		if finding.ChainID != "" {
			riskChains[finding.ChainID] = struct{}{}
		}
		if _, ok := seen[finding.ID]; ok {
			return model.AnalysisResult{}, fmt.Errorf("duplicate finding ID %q", finding.ID)
		}
		seen[finding.ID] = struct{}{}
	}
	result.AtRiskChains = len(riskChains)
	return result, nil
}

func Blast(ctx context.Context, g *graph.Graph, policy model.Policy, kind, id string) (*model.BlastRadius, error) {
	result, err := (blastradius.Analyzer{}).Analyze(ctx, g, policy, kind, id)
	return &result, err
}
