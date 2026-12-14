package metadata

import (
	"context"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Analyzer struct{}

func (Analyzer) Analyze(ctx context.Context, s *model.ClusterSnapshot) ([]model.Finding, error) {
	paths := append([]model.PathHealth(nil), s.Paths...)
	sort.Slice(paths, func(i, j int) bool { return paths[i].Path < paths[j].Path })
	seen := map[string]bool{}
	var findings []model.Finding
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		seen[path.Path] = true
		if path.State == "Healthy" {
			continue
		}
		reason := map[string]string{"ManagementPath": "ManagementPathDegraded", "MetadataPath": "MetadataPathDegraded", "DataPath": "DataPathDegraded", "ObservabilityPath": "ObservabilityPathDegraded"}[path.Path]
		if reason == "" {
			reason = "PathUnknown"
		}
		findings = append(findings, model.Finding{
			ID: "metadata:" + path.Path + ":" + path.State, Reason: reason,
			Severity: "warning", ResourceKind: path.Path, ResourceID: path.Path,
			Summary: path.Path + " is " + path.State, Evidence: []model.EvidenceLevel{model.ClusterConfirmed},
			Limitations: []string{"path health is not propagated to unrelated paths"},
		})
	}
	for _, required := range []string{"ManagementPath", "MetadataPath", "DataPath", "ObservabilityPath"} {
		if !seen[required] {
			findings = append(findings, model.Finding{
				ID: "metadata:" + required + ":Unknown", Reason: "StateUnknown", Severity: "warning",
				ResourceKind: required, ResourceID: required, Summary: required + " health is unknown",
				Evidence: []model.EvidenceLevel{model.TopologyDerived}, Limitations: []string{"missing health input"},
			})
		}
	}
	return findings, nil
}
