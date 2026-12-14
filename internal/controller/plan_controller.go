package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/workload"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
)

type MaintenancePlanReconciler struct {
	client.Client
	Reader      client.Reader
	Store       artifact.Store
	Workers     chan struct{}
	Now         func() time.Time
	ApprovalKey []byte
}

func (r *MaintenancePlanReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

func (r *MaintenancePlanReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, err
	}
	var p v1alpha1.StorageMaintenancePlan
	if err := r.reader().Get(ctx, request.NamespacedName, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if p.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}
	status := p.Status
	switch status.Phase {
	case "":
		hash, err := specHash(p.Spec)
		if err != nil {
			return ctrl.Result{}, err
		}
		status.Binding = v1alpha1.SimulationBinding{PlanUID: string(p.UID), Generation: p.Generation, SpecHash: hash}
		status.Phase = "Pending"
		return ctrl.Result{}, r.publish(ctx, &p, status, "PlanReceived", "plan inputs recorded")
	case "Failed", "Superseded":
		return ctrl.Result{}, nil
	case "Pending", "Simulating", "Simulated", "Approved":
	default:
		return ctrl.Result{}, fmt.Errorf("unrecognized maintenance plan phase")
	}
	approval := p.Spec.Approval
	if approval.Approved {
		if status.Phase != "Approved" && (status.Phase != "Simulated" || !status.FeasibleByModel || !verifiedApproval(r.ApprovalKey, &p, r.now())) {
			return ctrl.Result{}, r.reject(ctx, &p, "UntrustedApproval")
		}
	} else if hasApprovalFields(approval) || status.Phase == "Approved" {
		return ctrl.Result{}, r.reject(ctx, &p, "InvalidApproval")
	}
	inputs, err := r.resolve(ctx, &p)
	if err != nil {
		return ctrl.Result{}, r.inputFailure(ctx, &p, err)
	}
	if status.Phase == "Pending" {
		b := status.Binding
		if b.PlanUID != inputs.binding.PlanUID || b.Generation != inputs.binding.Generation || b.SpecHash != inputs.binding.SpecHash {
			return ctrl.Result{}, r.reject(ctx, &p, "InputsChanged")
		}
		status.Binding = inputs.binding
		status.Phase = "Simulating"
		return ctrl.Result{}, r.publish(ctx, &p, status, "SimulationStarted", "simulation inputs bound")
	}
	if status.Binding != inputs.binding {
		return ctrl.Result{}, r.reject(ctx, &p, "InputsChanged")
	}
	if status.Phase != "Simulating" {
		remaining := time.Unix(status.ValidUntilUnix, 0).Sub(r.now())
		if remaining <= 0 {
			return ctrl.Result{}, r.reject(ctx, &p, "SnapshotExpired")
		}
		if status.Phase == "Approved" || !approval.Approved {
			return ctrl.Result{RequeueAfter: min(remaining, 15*time.Second)}, nil
		}
	}
	if r.Workers != nil {
		select {
		case r.Workers <- struct{}{}:
			defer func() { <-r.Workers }()
		case <-ctx.Done():
			return ctrl.Result{}, ctx.Err()
		default:
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
	}
	snapshot, err := r.baseline(&p, inputs)
	if err != nil {
		return ctrl.Result{}, r.reject(ctx, &p, "InvalidSnapshot")
	}
	if status.Phase == "Simulating" {
		return ctrl.Result{}, r.simulate(ctx, &p, inputs, snapshot)
	}
	return ctrl.Result{}, r.approve(ctx, &p, inputs, snapshot)
}

func (r *MaintenancePlanReconciler) simulate(ctx context.Context, p *v1alpha1.StorageMaintenancePlan, i planInputs, snapshot *model.ClusterSnapshot) error {
	analysis, err := (simulator.Simulator{}).Simulate(ctx, snapshot, i.input)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, workload.ErrBudgetExceeded) {
			return r.phase(ctx, p, "Failed", workload.ErrBudgetExceeded.Error(), "workload correlation exceeds the analysis budget")
		}
		return r.phase(ctx, p, "Failed", "SimulationFailed", "simulation rejected the supplied inputs")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	manifest, err := r.Store.PutAnalysis(&analysis)
	if err != nil {
		return fmt.Errorf("publish analysis: %w", err)
	}
	status := p.Status
	status.Phase = "Simulated"
	status.ValidUntilUnix = i.deadline(snapshot)
	status.FeasibleByModel = analysis.FeasibleByModel
	status.AnalysisArtifactHash = manifest.ContentHash
	status.Risks = summaries(analysis.Candidate.Findings, 100)
	if blast := analysis.Candidate.Blast; blast != nil {
		status.Affected = v1alpha1.AffectedSummary{Targets: len(blast.FailedTargetIDs), Chains: len(blast.AffectedChainIDs), ChainTables: len(blast.AffectedTableIDs)}
	}
	return r.publishChecked(ctx, p, status, "AnalysisPublished", "deterministic simulation recorded")
}

func (r *MaintenancePlanReconciler) approve(ctx context.Context, p *v1alpha1.StorageMaintenancePlan, i planInputs, snapshot *model.ClusterSnapshot) error {
	status := p.Status
	analysis, err := r.Store.GetAnalysis(status.AnalysisArtifactHash, artifact.DefaultLimits())
	if err != nil || analysis.SimulatorVersion != simulator.Version || i.deadline(snapshot) != status.ValidUntilUnix {
		return r.reject(ctx, p, "InvalidAnalysis")
	}
	domain := i.domain(p)
	domain.Analysis = *analysis
	approval := p.Spec.Approval
	if err := planner.ValidateApproval(&domain, snapshot, i.input.Policy, p.Spec.Snapshot.Hash, status.AnalysisArtifactHash, approval.Approver, r.now()); err != nil {
		return r.reject(ctx, p, "ApprovalPreconditionFailed")
	}
	status.Phase = "Approved"
	status.Approval = v1alpha1.ApprovalStatus{ApprovedByHuman: true, Approver: approval.Approver, ApprovedAt: approval.ApprovedAt, SnapshotHash: p.Spec.Snapshot.Hash, AnalysisHash: status.AnalysisArtifactHash}
	return r.publishChecked(ctx, p, status, "RecommendationApproved", "human approval recorded for advice only")
}

func (r *MaintenancePlanReconciler) publishChecked(ctx context.Context, p *v1alpha1.StorageMaintenancePlan, status v1alpha1.StorageMaintenancePlanStatus, reason, message string) error {
	current, err := r.resolve(ctx, p)
	if err != nil {
		return r.inputFailure(ctx, p, err)
	}
	if current.binding != status.Binding || r.now().Unix() >= status.ValidUntilUnix {
		return r.reject(ctx, p, "InputsChanged")
	}
	return r.publish(ctx, p, status, reason, message)
}

func (r *MaintenancePlanReconciler) inputFailure(ctx context.Context, p *v1alpha1.StorageMaintenancePlan, err error) error {
	if errors.Is(err, errPlanInputs) || apierrors.IsNotFound(err) {
		return r.reject(ctx, p, "InvalidReferences")
	}
	return fmt.Errorf("read maintenance plan references: %w", err)
}

func (r *MaintenancePlanReconciler) reject(ctx context.Context, p *v1alpha1.StorageMaintenancePlan, reason string) error {
	if p.Status.Phase == "Pending" {
		return r.phase(ctx, p, "Failed", reason, "plan preconditions were not met")
	}
	return r.phase(ctx, p, "Superseded", reason, "plan is no longer current, create a new plan")
}

func (r *MaintenancePlanReconciler) phase(ctx context.Context, p *v1alpha1.StorageMaintenancePlan, next, reason, message string) error {
	status := p.Status
	status.Phase = next
	return r.publish(ctx, p, status, reason, message)
}

func (r *MaintenancePlanReconciler) publish(ctx context.Context, p *v1alpha1.StorageMaintenancePlan, status v1alpha1.StorageMaintenancePlanStatus, reason, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := planner.Transition(&model.MaintenancePlan{Phase: p.Status.Phase}, status.Phase); err != nil {
		return err
	}
	old := p.DeepCopy()
	status.AcceptedByMgmtd, status.ObservedInCluster, status.PerformanceValidated = false, false, false
	status.Conditions = nil
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{Type: status.Phase, Status: metav1.ConditionTrue, Reason: reason, Message: message, ObservedGeneration: p.Generation, LastTransitionTime: metav1.NewTime(r.now())})
	p.Status = status
	if err := r.Status().Patch(ctx, p, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	ctrl.LoggerFrom(ctx).Info("maintenance plan status updated", "uid", p.UID, "generation", p.Generation, "previousResourceVersion", old.ResourceVersion, "phase", status.Phase, "reason", reason, "snapshot", p.Spec.Snapshot.Hash, "analysis", status.AnalysisArtifactHash, "approver", status.Approval.Approver)
	return nil
}

func (r *MaintenancePlanReconciler) SetupWithManager(manager ctrl.Manager) error {
	if r.Reader == nil {
		r.Reader = manager.GetAPIReader()
	}
	if r.Workers == nil {
		r.Workers = make(chan struct{}, 2)
	}
	if cap(r.Workers) == 0 {
		return fmt.Errorf("simulation worker capacity must be positive")
	}
	return ctrl.NewControllerManagedBy(manager).For(&v1alpha1.StorageMaintenancePlan{}).WithOptions(controller.Options{MaxConcurrentReconciles: cap(r.Workers)}).Complete(r)
}

func summaries(findings []model.Finding, limit int) []v1alpha1.FindingSummary {
	out := make([]v1alpha1.FindingSummary, 0, min(len(findings), limit))
	for _, severity := range []string{"critical", "warning", "info", ""} {
		for _, f := range findings {
			if len(out) == limit {
				return out
			}
			if f.Severity != severity && (severity != "" || f.Severity == "critical" || f.Severity == "warning" || f.Severity == "info") {
				continue
			}
			out = append(out, v1alpha1.FindingSummary{ID: boundedText(f.ID, 256), Reason: boundedText(f.Reason, 128), Severity: boundedText(f.Severity, 32), Summary: boundedText(f.Summary, 512)})
		}
	}
	return out
}

func boundedText(value string, n int) string {
	if len(value) <= n {
		return value
	}
	for i := range value {
		if i >= n {
			return value[:i]
		}
	}
	return value
}
