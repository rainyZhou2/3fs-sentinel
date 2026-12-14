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
	Nodes                                []string
	Secondary                            string
	MaxBatch, MaxEvaluations             int
	MaxRoleChains, RoleOffset, RoleLimit int
}

func (r Request) Validate(g *graph.Graph) error {
	if len(r.Nodes) == 0 || len(r.Nodes) > 64 || r.MaxBatch < 1 || r.MaxBatch > 64 || r.MaxEvaluations < 1 || r.MaxEvaluations > 512 {
		return fmt.Errorf("expected 1..64 nodes, batch size 1..64 and 1..512 evaluations")
	}
	if r.MaxRoleChains < 0 || r.MaxRoleChains > 8192 || r.RoleOffset < 0 || r.RoleOffset > 1_000_000 || r.RoleLimit < 0 || r.RoleLimit > 128 {
		return fmt.Errorf("invalid role analysis budget or page")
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
	ScheduleHash         string    `json:"scheduleHash,omitempty"`
	AssessedAt           time.Time `json:"assessedAt"`
	ValidUntil           time.Time `json:"validUntil"`
	ScreenedRoleChains   int       `json:"screenedRoleChains"`
	SnapshotHash         string    `json:"snapshotHash"`
	PolicyHash           string    `json:"policyHash"`
	SimulatorVersion     string    `json:"simulatorVersion"`
	Complete             bool      `json:"complete"`
	Evaluations          int       `json:"evaluations"`
	RequiresRevalidation bool      `json:"requiresRevalidation"`
	Batches              []Batch   `json:"batches"`
	Blocked              []Batch   `json:"blocked,omitempty"`
	Deferred             []string  `json:"budgetExhaustedNodes,omitempty"`
	Splits               []Split   `json:"splits,omitempty"`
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
	model.ImpactChange
	Checks   []model.FeasibilityCheck `json:"checks"`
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
	if r.RoleLimit == 0 {
		r.RoleLimit = DefaultRoleLimit
	}
	if r.MaxRoleChains == 0 {
		r.MaxRoleChains = DefaultRoleBudget
	}
	out.AssessedAt = g.Snapshot().CreatedAt
	out.ValidUntil = planner.ValidUntil(g.Snapshot(), in.Policy)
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
			next.Secondary = &Stress{ImpactChange: simulator.ImpactChange(b.Candidate, stress.Candidate), Checks: stress.Checks, Node: r.Secondary, Hash: digest, Feasible: ok, Stages: stress.Maintenance.Stages}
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
				next.Alternative, err = reviewRoles(ctx, g, in.Policy, r, b, &out, evaluate)
				if err != nil {
					return out, err
				}
			}
			out.Blocked = append(out.Blocked, next)
		}
		i++
	}
	flush()
	out.Complete = len(out.Blocked) == 0 && len(out.Deferred) == 0
	if err := ctx.Err(); err != nil {
		return out, err
	}
	var err error
	out.ScheduleHash, err = model.CanonicalHash(out)
	return out, err
}
