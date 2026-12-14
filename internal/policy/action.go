package policy

import (
	"fmt"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"k8s.io/apimachinery/pkg/util/validation"
	strictjson "sigs.k8s.io/json"
)

func PlanAction(spec v1alpha1.PlanAction, config []byte) (model.Action, error) {
	kind := model.ActionType(spec.Type)
	if spec.Type == "SimulateNodeMaintenance" {
		kind = model.EvaluateMaintenance
	}
	action := model.Action{Type: kind}
	switch kind {
	case model.EvaluateMaintenanceBatch:
		if spec.ActionConfigMapRef != nil {
			return model.Action{}, fmt.Errorf("maintenance batch must be inline")
		}
		action.NodeIDs, action.SecondaryNodeID = spec.NodeIDs, spec.SecondaryNodeID
		spec.NodeIDs, spec.SecondaryNodeID = nil, ""
	case model.FailNode, model.EvaluateMaintenance:
		action.ResourceID, spec.NodeID = spec.NodeID, ""
	case model.FailSSD:
		action.ResourceID, spec.SSDID = spec.SSDID, ""
	case model.FailRack:
		action.ResourceID, spec.RackID = spec.RackID, ""
	case model.FailNetworkDomain:
		action.ResourceID, spec.NetworkDomainID = spec.NetworkDomainID, ""
	case model.SetTargetState:
		action.TargetID, action.State = spec.TargetID, model.ServingState(spec.State)
		spec.TargetID, spec.State = "", ""
	case model.AddRecoveryLoad, model.EvaluateChainCandidate:
	default:
		return model.Action{}, fmt.Errorf("unsupported plan action")
	}
	if spec.NodeIDs != nil || spec.SecondaryNodeID != "" || spec.NodeID != "" || spec.RackID != "" || spec.SSDID != "" || spec.NetworkDomainID != "" || spec.TargetID != "" || spec.State != "" {
		return model.Action{}, fmt.Errorf("unexpected plan action fields")
	}
	if ref := spec.ActionConfigMapRef; ref != nil {
		if len(validation.IsDNS1123Subdomain(ref.Name)) != 0 || action.ResourceID != "" || action.TargetID != "" || action.State != "" {
			return model.Action{}, fmt.Errorf("action requires a valid ConfigMap name without inline fields")
		}
		var configured model.Action
		if fields, err := strictjson.UnmarshalStrict(config, &configured); err != nil || len(fields) != 0 || configured.Type != kind {
			return model.Action{}, fmt.Errorf("invalid or mismatched action.json")
		}
		action = configured
	} else if config != nil {
		return model.Action{}, fmt.Errorf("unreferenced action configuration")
	}
	return action, action.Validate()
}
