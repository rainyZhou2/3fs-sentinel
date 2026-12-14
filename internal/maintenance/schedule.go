package maintenance

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
)

type Request struct {
	Nodes                    []string
	Secondary                string
	MaxBatch, MaxEvaluations int
}

func (r Request) Validate(g *graph.Graph) error {
	if len(r.Nodes) == 0 || len(r.Nodes) > 64 || r.MaxBatch < 1 || r.MaxBatch > 64 || r.MaxEvaluations < 1 || r.MaxEvaluations > 512 {
		return fmt.Errorf("expected 1..64 nodes, batch size 1..64 and 1..512 evaluations")
	}
	ids := slices.Clone(r.Nodes)
	if r.Secondary != "" {
		ids = append(ids, r.Secondary)
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if strings.TrimSpace(id) != id || seen[id] {
			return fmt.Errorf("invalid or duplicate node")
		}
		if _, err := g.TargetsForResource("Node", id); err != nil {
			return err
		}
		seen[id] = true
	}
	return nil
}

func Baseline(s *model.ClusterSnapshot, hash string, p model.Policy, at time.Time) (model.SimulationInput, error) {
	plan := model.MaintenancePlan{ClusterRef: p.ClusterRef, PolicyRef: p.Name, SnapshotHash: hash, ConfigVersion: s.ConfigVersion, ObservedAt: s.ObservedAt.Truncate(time.Second), Approval: model.Approval{Required: p.Guardrails.RequireApproval}}
	if err := planner.ValidateBaseline(&plan, s, p, hash, at); err != nil {
		return model.SimulationInput{}, err
	}
	digest, err := model.CanonicalHash(p)
	return model.SimulationInput{Policy: p, SnapshotHash: hash, PolicyHash: digest, ChainConfigVersion: s.ConfigVersion, SimulatorVersion: simulator.Version}, err
}

type Schedule struct {
	SnapshotHash         string   `json:"snapshotHash"`
	PolicyHash           string   `json:"policyHash"`
	SimulatorVersion     string   `json:"simulatorVersion"`
	Complete             bool     `json:"complete"`
	Evaluations          int      `json:"evaluations"`
	RequiresRevalidation bool     `json:"requiresRevalidation"`
	Batches              []Batch  `json:"batches"`
	Blocked              []Batch  `json:"blocked,omitempty"`
	Deferred             []string `json:"budgetExhaustedNodes,omitempty"`
	Splits               []Split  `json:"splits,omitempty"`
}

type Split struct {
	Nodes  []string `json:"nodes"`
	Reason string   `json:"reason"`
}

type Batch struct {
	*model.MaintenanceAssessment
	Actions        []model.Action `json:"actions"`
	SimulationHash string         `json:"simulationHash"`
	AffectedChains int            `json:"affectedChains"`
	Secondary      *Stress        `json:"secondary,omitempty"`
	Alternative    *Alternative   `json:"roleAlternative,omitempty"`
}

type Stress struct {
	Node     string                   `json:"node"`
	Hash     string                   `json:"hash"`
	Feasible bool                     `json:"feasibleByModel"`
	Stages   []model.MaintenanceStage `json:"stages"`
}

// Schedule against one immutable observation. Each accepted prefix is backed by
// its own simulation, so a failed extension cannot invalidate an earlier result.
func Build(ctx context.Context, g *graph.Graph, in model.SimulationInput, r Request) (Schedule, error) {
	out := Schedule{SnapshotHash: in.SnapshotHash, PolicyHash: in.PolicyHash, SimulatorVersion: simulator.Version, RequiresRevalidation: true}
	if err := r.Validate(g); err != nil {
		return out, err
	}
	nodes := slices.Sorted(slices.Values(r.Nodes))
	evaluate := func(actions []model.Action) (model.AnalysisBundle, string, error) {
		out.Evaluations++
		in.Actions = actions
		b, err := (simulator.Simulator{}).Simulate(ctx, g.Snapshot(), in)
		if err != nil {
			return b, "", err
		}
		h, err := model.CanonicalHash(b)
		return b, h, err
	}
	cost := 1
	if r.Secondary != "" {
		cost++
	}
	var current Batch
	flush := func() {
		if current.MaintenanceAssessment != nil {
			out.Batches = append(out.Batches, current)
			current = Batch{}
		}
	}
	for i := 0; i < len(nodes); {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if out.Evaluations+cost > r.MaxEvaluations {
			out.Deferred = nodes[i:]
			break
		}
		proposal := append(slices.Clone(current.Actions), model.Action{Type: model.EvaluateMaintenance, ResourceID: nodes[i]})
		b, h, err := evaluate(proposal)
		if err != nil {
			return out, err
		}
		next := Batch{MaintenanceAssessment: b.Maintenance, Actions: proposal, SimulationHash: h, AffectedChains: len(b.Candidate.Blast.AffectedChainIDs)}
		ok := b.FeasibleByModel
		if ok && r.Secondary != "" {
			stress, digest, err := evaluate(append(slices.Clone(proposal), model.Action{Type: model.FailNode, ResourceID: r.Secondary}))
			if err != nil {
				return out, err
			}
			ok = stress.FeasibleByModel
			next.Secondary = &Stress{Node: r.Secondary, Hash: digest, Feasible: ok, Stages: stress.Maintenance.Stages}
		}
		if !ok && len(proposal) > 1 {
			why := "CombinedGuardrail"
			if next.SharedChains > 0 {
				why = "SharedMaintenanceChain"
			}
			out.Splits = append(out.Splits, Split{Nodes: next.Nodes, Reason: why})
			flush()
			continue
		}
		if ok {
			current = next
			if len(current.Nodes) == r.MaxBatch {
				flush()
			}
		} else {
			if next.RoleRisks > 0 {
				alt := roleAlternative(g, in.Policy, nodes[i], next.RoleRisks)
				next.Alternative = &alt
				if len(alt.Chains) > 0 && out.Evaluations < r.MaxEvaluations {
					a, digest, err := evaluate([]model.Action{{Type: model.EvaluateChainCandidate, CandidateChains: alt.Chains}, {Type: model.FailNode, ResourceID: nodes[i]}})
					if err != nil {
						return out, err
					}
					alt.Hash = digest
					alt.Checks = a.Checks
					alt.Status = "ProjectionBlocked"
					if a.FeasibleByModel {
						alt.Status = "RequiresObservedPlacement"
					}
				}
			}
			out.Blocked = append(out.Blocked, next)
		}
		i++
	}
	flush()
	out.Complete = len(out.Blocked) == 0 && len(out.Deferred) == 0
	return out, nil
}

type Alternative struct {
	Status string                   `json:"status"`
	Chains []model.Chain            `json:"candidateChains,omitempty"`
	Hash   string                   `json:"projectionHash,omitempty"`
	Checks []model.FeasibilityCheck `json:"checks,omitempty"`
}

// Only consider a bounded, same-membership permutation. Never turn this
// counterfactual into a maintenance pass or a command to change the cluster.
func roleAlternative(g *graph.Graph, p model.Policy, node string, count int) Alternative {
	if count > 32 {
		return Alternative{Status: "CandidateLimit"}
	}
	var chains []model.Chain
	for _, chain := range g.Snapshot().Chains {
		ids := chain.OrderedTargetIDs
		for _, i := range []int{0, len(ids) - 1} {
			t, _ := g.Target(ids[i])
			if t.NodeID != node {
				continue
			}
			found := false
			for j := 1; j < len(ids)-1; j++ {
				c := model.Chain{ID: chain.ID, Version: chain.Version, OrderedTargetIDs: slices.Clone(ids)}
				c.OrderedTargetIDs[i], c.OrderedTargetIDs[j] = ids[j], ids[i]
				if g.ValidatePlacement(c, p) == nil {
					chains = append(chains, c)
					found = true
					break
				}
			}
			if !found {
				return Alternative{Status: "NoValidInternalSwap"}
			}
			break
		}
	}
	return Alternative{Status: "BudgetExhausted", Chains: chains}
}
