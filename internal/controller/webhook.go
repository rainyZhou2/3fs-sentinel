package controller

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	"gomodules.xyz/jsonpatch/v2"
	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	strictjson "sigs.k8s.io/json"
)

func (r *MaintenancePlanReconciler) MaintenancePlanAdmission() admission.HandlerFunc {
	return func(ctx context.Context, request admission.Request) admission.Response {
		if ctx.Err() != nil || request.SubResource != "" || (request.Operation != admissionv1.Create && request.Operation != admissionv1.Update) {
			return admission.Denied("unsupported maintenance plan operation")
		}
		var plan v1alpha1.StorageMaintenancePlan
		if fields, err := strictjson.UnmarshalStrict(request.Object.Raw, &plan); err != nil || len(fields) > 0 || plan.Name != request.Name || plan.Namespace != request.Namespace {
			return admission.Denied("invalid maintenance plan")
		}
		a := plan.Spec.Approval
		if request.Operation == admissionv1.Create {
			if a.Approved || hasApprovalFields(a) || !validReferences(plan.Spec) {
				return admission.Denied("create an unapproved plan with valid references")
			}
			if plan.Spec.Action.ActionConfigMapRef == nil {
				if _, err := policy.PlanAction(plan.Spec.Action, nil); err != nil {
					return admission.Denied("invalid inline action")
				}
			}
			return admission.Allowed("plan accepted")
		}
		var old v1alpha1.StorageMaintenancePlan
		if fields, err := strictjson.UnmarshalStrict(request.OldObject.Raw, &old); err != nil || len(fields) > 0 || old.UID == "" || old.UID != plan.UID || old.Name != plan.Name || old.Namespace != plan.Namespace || old.ResourceVersion == "" || old.ResourceVersion != plan.ResourceVersion || old.DeletionTimestamp != nil {
			return admission.Denied("plan identity or version changed")
		}
		if reflect.DeepEqual(old.Spec, plan.Spec) {
			return admission.Allowed("unchanged plan")
		}
		expected := old.Spec
		expected.Approval.Approved = true
		expected.Approval.ReviewedAnalysisHash = old.Status.AnalysisArtifactHash
		if old.Spec.Approval.Approved || hasApprovalFields(old.Spec.Approval) || !reflect.DeepEqual(expected, plan.Spec) || old.Status.Phase != "Simulated" || !old.Status.FeasibleByModel || old.Status.AnalysisArtifactHash == "" {
			return admission.Denied("only approval of an unchanged, feasible simulation is allowed")
		}
		user := request.UserInfo
		if strings.TrimSpace(user.Username) == "" || strings.HasPrefix(user.Username, "system:") || !slices.Contains(user.Groups, "3fsrf:approvers") || slices.Contains(user.Groups, "system:unauthenticated") || request.DryRun != nil && *request.DryRun {
			return admission.Denied("approval requires an authenticated human approver and a live request")
		}
		timestamp := metav1.NewTime(r.now().Truncate(time.Second))
		binding := old.Status.Binding
		hash, err := specHash(old.Spec)
		if err != nil || binding.PlanUID != string(old.UID) || binding.Generation != old.Generation || old.Generation <= 0 || binding.SpecHash != hash || binding.InputHash == "" || timestamp.Unix() >= old.Status.ValidUntilUnix || timestamp.Before(&old.Spec.Snapshot.ObservedAt) {
			return admission.Denied("missing or expired simulation binding")
		}
		ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		if len(r.ApprovalKey) < sha256.Size {
			return admission.Denied("trusted approval is unavailable")
		}
		if _, err := r.review(ctx, &old); err != nil {
			return admission.Denied("reviewed analysis or simulation inputs unavailable or changed")
		}
		a.Approver = user.Username
		a.ApprovedAt = &timestamp
		proof, err := approvalProof(r.ApprovalKey, &old, a)
		if err != nil {
			return admission.Denied("trusted approval is unavailable")
		}
		if ctx.Err() != nil || r.now().Unix() >= old.Status.ValidUntilUnix {
			return admission.Denied("approval evidence expired during review")
		}
		a.Proof = proof
		return admission.Patched("approval bound to simulation", jsonpatch.JsonPatchOperation{Operation: "replace", Path: "/spec/approval", Value: a})
	}
}

func hasApprovalFields(a v1alpha1.ApprovalSpec) bool {
	return a.ReviewedAnalysisHash != "" || a.Approver != "" || a.ApprovedAt != nil || a.Proof != ""
}

func validReferences(s v1alpha1.MaintenancePlanSpec) bool {
	version, err := model.CanonicalVersion(s.Snapshot.ConfigVersion)
	if err != nil || version != s.Snapshot.ConfigVersion || s.Snapshot.ObservedAt.IsZero() || len(validation.IsDNS1123Subdomain(s.ClusterRef)) != 0 || len(validation.IsDNS1123Subdomain(s.PolicyRef)) != 0 {
		return false
	}
	if s.Action.Type == string(model.EvaluateMaintenanceBatch) {
		return s.Approval.Required && s.Action.ActionConfigMapRef == nil
	}
	return s.Action.ActionConfigMapRef == nil || len(validation.IsDNS1123Subdomain(s.Action.ActionConfigMapRef.Name)) == 0
}

func specHash(spec v1alpha1.MaintenancePlanSpec) (string, error) {
	spec.Approval = v1alpha1.ApprovalSpec{Required: spec.Approval.Required}
	return model.CanonicalHash(spec)
}

func approvalProof(key []byte, plan *v1alpha1.StorageMaintenancePlan, a v1alpha1.ApprovalSpec) (string, error) {
	if len(key) < sha256.Size {
		return "", fmt.Errorf("approval signing disabled")
	}
	a.Proof = ""
	statement := struct {
		Domain, Namespace, Name, UID, AnalysisHash string
		Binding                                    v1alpha1.SimulationBinding
		Approval                                   v1alpha1.ApprovalSpec
	}{"storage.3fsrf.io/approval/v1alpha1", plan.Namespace, plan.Name, string(plan.UID), plan.Status.AnalysisArtifactHash, plan.Status.Binding, a}
	mac := hmac.New(sha256.New, key)
	if err := json.NewEncoder(mac).Encode(statement); err != nil {
		return "", err
	}
	return hex.EncodeToString(mac.Sum(nil)), nil
}

func verifiedApproval(key []byte, p *v1alpha1.StorageMaintenancePlan, now time.Time) bool {
	a := p.Spec.Approval
	proof, err := approvalProof(key, p, a)
	return err == nil && a.ReviewedAnalysisHash != "" && a.ReviewedAnalysisHash == p.Status.AnalysisArtifactHash && a.Approved && a.Approver != "" && a.ApprovedAt != nil && !a.ApprovedAt.Before(&p.Spec.Snapshot.ObservedAt) && !a.ApprovedAt.Time.After(now) && hmac.Equal([]byte(proof), []byte(a.Proof))
}
