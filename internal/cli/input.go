package cli

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/policy"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	kyaml "k8s.io/apimachinery/pkg/util/yaml"
	strictjson "sigs.k8s.io/json"
	"sigs.k8s.io/yaml"
)

func readInput(path string, limit int64, private bool) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, fmt.Errorf("input is not a regular file within the size limit")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	current, err := file.Stat()
	if err != nil || !os.SameFile(info, current) || (private && current.Mode().Perm()&0177 != 0) {
		return nil, errors.Join(fmt.Errorf("invalid input file or permissions"), err, file.Close())
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err = errors.Join(err, file.Close()); err != nil {
		return nil, err
	}
	if len(data) == 0 || int64(len(data)) > limit {
		return nil, fmt.Errorf("input size outside limits")
	}
	return data, nil
}

func readPlan(path string, m artifact.Manifest, p model.Policy) (model.MaintenancePlan, error) {
	var plan model.MaintenancePlan
	data, err := readInput(path, 1<<20, false)
	if err != nil {
		return plan, err
	}
	docs := kyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	raw, err := docs.Read()
	if err != nil {
		return plan, err
	}
	if _, err := docs.Read(); err != io.EOF {
		return plan, fmt.Errorf("expected exactly one plan document")
	}
	data, err = yaml.YAMLToJSONStrict(raw)
	if err != nil {
		return plan, err
	}
	var meta struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return plan, err
	}
	plan = model.MaintenancePlan{APIVersion: model.PlanAPIVersion, ClusterRef: p.ClusterRef, PolicyRef: p.Name, ConfigVersion: m.ConfigVersion, SnapshotHash: m.ContentHash, ObservedAt: m.SourceStart.Truncate(time.Second), Approval: model.Approval{Required: p.Guardrails.RequireApproval}}
	switch meta.Kind {
	case "":
		problems, err := strictjson.UnmarshalStrict(data, &plan)
		if err != nil || len(problems) > 0 {
			return plan, errors.Join(err, errors.Join(problems...))
		}
		if plan.APIVersion != model.PlanAPIVersion || plan.Approval.Approved || plan.Approval.Approver != "" || !plan.Approval.ApprovedAt.IsZero() || plan.Approval.AnalysisHash != "" || plan.Approval.SnapshotHash != "" || plan.ApprovedByHuman || plan.PerformanceValidated || plan.AcceptedByMgmtd || plan.ObservedInCluster || plan.FeasibleByModel || (plan.Phase != "" && plan.Phase != "Pending") || plan.Analysis.APIVersion != "" || len(plan.Conditions) > 0 {
			return plan, fmt.Errorf("a pending, unapproved plan is required")
		}
	case "StorageMaintenancePlan":
		var value v1alpha1.StorageMaintenancePlan
		problems, err := strictjson.UnmarshalStrict(data, &value)
		if err != nil || len(problems) > 0 {
			return plan, errors.Join(err, errors.Join(problems...))
		}
		spec := value.Spec
		if value.APIVersion != v1alpha1.GroupVersion.String() || value.Name == "" || spec.Approval.Approved || spec.Approval.ReviewedAnalysisHash != "" || spec.Approval.Approver != "" || spec.Approval.Proof != "" || spec.Approval.ApprovedAt != nil || spec.Action.ActionConfigMapRef != nil || (value.Status.Phase != "" && value.Status.Phase != "Pending") {
			return plan, fmt.Errorf("a pending unapproved plan with inline action is required")
		}
		plan.Name = value.Name
		plan.ClusterRef, plan.PolicyRef = spec.ClusterRef, spec.PolicyRef
		plan.SnapshotHash, plan.ConfigVersion, plan.ObservedAt = spec.Snapshot.Hash, spec.Snapshot.ConfigVersion, spec.Snapshot.ObservedAt.Time
		plan.Approval.Required = spec.Approval.Required
		plan.Action, err = policy.PlanAction(spec.Action, nil)
		if err != nil {
			return plan, err
		}
	default:
		return plan, fmt.Errorf("unsupported plan kind")
	}
	if plan.SnapshotHash != m.ContentHash || plan.ConfigVersion != m.ConfigVersion || plan.ClusterRef != p.ClusterRef || plan.PolicyRef != p.Name || (!plan.ObservedAt.Equal(m.SourceStart.Truncate(time.Second)) && !plan.ObservedAt.Equal(m.SourceStart)) {
		return plan, fmt.Errorf("plan does not reference the supplied snapshot and policy")
	}
	plan.ObservedAt = plan.ObservedAt.Truncate(time.Second)
	return plan, plan.Action.Validate()
}

func readSimulation(file, actionFile string, m artifact.Manifest, p model.Policy) (model.MaintenancePlan, []model.Action, error) {
	if actionFile == "" {
		plan, err := readPlan(file, m, p)
		return plan, []model.Action{plan.Action}, err
	}
	plan := model.MaintenancePlan{APIVersion: model.PlanAPIVersion, ClusterRef: p.ClusterRef, PolicyRef: p.Name, SnapshotHash: m.ContentHash, ConfigVersion: m.ConfigVersion, ObservedAt: m.SourceStart.Truncate(time.Second), Approval: model.Approval{Required: p.Guardrails.RequireApproval}}
	data, err := readInput(actionFile, 16<<20, false)
	if err != nil {
		return plan, nil, err
	}
	var actions []model.Action
	if issues, err := strictjson.UnmarshalStrict(data, &actions); err != nil || len(issues) > 0 || len(actions) == 0 || len(actions) > 256 {
		return plan, nil, fmt.Errorf("expected 1 to 256 strict JSON actions")
	}
	for _, action := range actions {
		if err := action.Validate(); err != nil {
			return plan, nil, err
		}
	}
	return plan, actions, nil
}
