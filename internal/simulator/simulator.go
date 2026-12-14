package simulator

import (
	"context"

	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/blastradius"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

const Version = model.SimulatorVersion

type Simulator struct{}

func (Simulator) Simulate(ctx context.Context, snapshot *model.ClusterSnapshot, input model.SimulationInput) (model.AnalysisBundle, error) {
	if err := ctx.Err(); err != nil {
		return model.AnalysisBundle{}, err
	}
	if snapshot == nil {
		return model.AnalysisBundle{}, fmt.Errorf("snapshot is nil")
	}
	if err := input.Validate(); err != nil {
		return model.AnalysisBundle{}, err
	}
	if input.ChainConfigVersion != snapshot.ConfigVersion {
		return model.AnalysisBundle{}, fmt.Errorf("chain config version mismatch")
	}
	if len(input.Actions) == 1 && input.Actions[0].Type == model.EvaluateMaintenanceBatch {
		return simulateBatch(ctx, snapshot, input)
	}
	bundle := model.AnalysisBundle{ClusterID: snapshot.ClusterID, ObservedAt: snapshot.ObservedAt, SnapshotCreatedAt: snapshot.CreatedAt, APIVersion: model.AnalysisAPIVersion, SnapshotHash: input.SnapshotHash, ChainConfigVersion: input.ChainConfigVersion, PolicyHash: input.PolicyHash, SimulatorVersion: input.SimulatorVersion, Seed: input.Seed, Input: input, ChunkLevelVerified: false, Limitations: []string{"chunkLevelVerified=false", "no mgmtd configuration change was executed"}}
	baseGraph, err := graph.Build(snapshot)
	if err != nil {
		return model.AnalysisBundle{}, err
	}
	bundle.Baseline, err = (analyzer.Runner{}).Run(ctx, baseGraph, input.Policy, nil)
	if err != nil {
		return model.AnalysisBundle{}, err
	}
	overlay := snapshot.Clone()
	failedSet := map[string]struct{}{}
	for _, action := range input.Actions {
		if err := ctx.Err(); err != nil {
			return model.AnalysisBundle{}, err
		}
		if err := applyAction(overlay, baseGraph, input.Policy, action, failedSet); err != nil {
			return model.AnalysisBundle{}, fmt.Errorf("apply %s: %w", action.Type, err)
		}
	}
	disableFailedPaths(overlay, input.Actions)
	candidateGraph, err := graph.Build(overlay)
	if err != nil {
		return model.AnalysisBundle{}, err
	}
	var blast *model.BlastRadius
	if len(failedSet) > 0 {
		failed := make([]string, 0, len(failedSet))
		for id := range failedSet {
			failed = append(failed, id)
		}
		result, err := (blastradius.Analyzer{}).AnalyzeTargets(ctx, candidateGraph, input.Policy, "Composite", "simulation", failed)
		if err != nil {
			return model.AnalysisBundle{}, err
		}
		blast = &result
		bundle.Limitations = append(bundle.Limitations, "redirection models: "+strings.Join(input.Policy.RedistributionModels, ", "))
	}
	bundle.Candidate, err = (analyzer.Runner{}).Run(ctx, candidateGraph, input.Policy, blast)
	if err != nil {
		return model.AnalysisBundle{}, err
	}
	if len(input.Actions) > 0 {
		for i := range bundle.Candidate.Workload {
			w := &bundle.Candidate.Workload[i]
			if w.Level == model.ContributingFactor {
				w.Level = model.Correlated
				w.Summary = "scenario exposure only; simulated load cannot explain an observed breach"
			}
		}
	}
	if slices.ContainsFunc(input.Actions, func(a model.Action) bool { return a.Type == model.EvaluateChainCandidate }) {
		bundle.Limitations = append(bundle.Limitations, "placement transfers measured position traffic without estimating migration bytes")
	}
	assess(&bundle, candidateGraph, baseGraph)
	if err := maintenance(ctx, &bundle, baseGraph); err != nil {
		return model.AnalysisBundle{}, err
	}
	sort.Strings(bundle.Limitations)
	bundle.Limitations = unique(bundle.Limitations)
	return bundle, nil
}

func failureKind(action model.ActionType) string {
	switch action {
	case model.FailSSD:
		return "SSD"
	case model.FailNode, model.EvaluateMaintenance:
		return "Node"
	case model.FailRack:
		return "Rack"
	case model.FailNetworkDomain:
		return "NetworkDomain"
	}
	return ""
}

func applyAction(snapshot *model.ClusterSnapshot, g *graph.Graph, p model.Policy, action model.Action, failed map[string]struct{}) error {
	switch action.Type {
	case model.FailSSD, model.FailNode, model.FailRack, model.FailNetworkDomain, model.EvaluateMaintenance:
		kind := failureKind(action.Type)
		targets, err := g.TargetsForResource(kind, action.ResourceID)
		if err != nil {
			return err
		}
		set := map[string]struct{}{}
		for _, id := range targets {
			set[id] = struct{}{}
			failed[id] = struct{}{}
		}
		for i := range snapshot.Targets {
			if _, ok := set[snapshot.Targets[i].ID]; ok {
				snapshot.Targets[i].State = model.Offline
			}
		}
	case model.SetTargetState:
		found := false
		for i := range snapshot.Targets {
			if snapshot.Targets[i].ID == action.TargetID {
				snapshot.Targets[i].State = action.State
				if action.State == model.Serving {
					delete(failed, action.TargetID)
				} else {
					failed[action.TargetID] = struct{}{}
				}
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("target %q not found", action.TargetID)
		}
	case model.AddRecoveryLoad:
		seen := map[string]struct{}{}
		for _, task := range snapshot.Recoveries {
			seen[task.ID] = struct{}{}
		}
		for _, task := range action.RecoveryTasks {
			if task.ID == "" {
				return fmt.Errorf("recovery task ID is required")
			}
			if _, ok := seen[task.ID]; ok {
				return fmt.Errorf("duplicate recovery task %q", task.ID)
			}
			seen[task.ID] = struct{}{}
			snapshot.Recoveries = append(snapshot.Recoveries, task)
		}
	case model.EvaluateChainCandidate:
		return applyPlacement(snapshot, g, p, action)
	default:
		return fmt.Errorf("unsupported action %q", action.Type)
	}
	return nil
}

func unique(in []string) []string {
	seen := map[string]struct{}{}
	out := in[:0]
	for _, value := range in {
		if _, ok := seen[value]; !ok {
			seen[value] = struct{}{}
			out = append(out, value)
		}
	}
	return out
}

func disableFailedPaths(s *model.ClusterSnapshot, actions []model.Action) {
	if len(s.Recoveries) == 0 {
		return
	}
	failed := map[string]bool{}
	for _, action := range actions {
		if action.Type == model.FailNetworkDomain {
			failed[action.ResourceID] = true
		}
	}
	paths := map[string]bool{}
	for _, domain := range s.FailureDomains {
		if !failed[domain.ID] || (domain.Type != "NetworkDomain" && domain.Type != "networkDomain") {
			continue
		}
		for _, id := range domain.NetworkPaths {
			paths[id] = true
		}
	}
	for i, task := range s.Recoveries {
		if paths[task.NetworkPathID] {
			s.Recoveries[i].NetworkCapacityBPS.Known = false
		}
	}
}
