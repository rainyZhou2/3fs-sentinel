package hardware

import (
	"context"
	"fmt"
	strict "sigs.k8s.io/json"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Config struct {
	ObservedAt     time.Time             `json:"observedAt"`
	Nodes          []model.ServiceNode   `json:"nodes"`
	Targets        []model.Target        `json:"targets"`
	FailureDomains []model.FailureDomain `json:"failureDomains"`
	Metrics        []model.TargetMetrics `json:"metrics"`
	Recoveries     []model.RecoveryTask  `json:"recoveries"`
}
type Provider struct{ Config Config }

func Parse(data []byte) (Provider, error) {
	var config Config
	if issues, err := strict.UnmarshalStrict(data, &config); err != nil || len(issues) > 0 {
		return Provider{}, fmt.Errorf("invalid hardware configuration")
	}
	if config.ObservedAt.IsZero() {
		return Provider{}, fmt.Errorf("hardware observedAt is required")
	}
	return Provider{Config: config}, nil
}
func (p Provider) Name() string { return "hardware" }
func (p Provider) Capabilities(context.Context) (model.CapabilitySet, error) {
	return model.CapabilitySet{}, nil
}
func (p Provider) Collect(ctx context.Context, input model.CollectInput) (model.Fragment, error) {
	if err := ctx.Err(); err != nil {
		return model.Fragment{}, err
	}
	fragment := model.Fragment{Source: "hardware", ObservedAt: p.Config.ObservedAt, Complete: true, Nodes: p.Config.Nodes, Targets: slices.Clone(p.Config.Targets), FailureDomains: p.Config.FailureDomains, Metrics: p.Config.Metrics, Recoveries: p.Config.Recoveries}
	for i := range fragment.Targets {
		fragment.Targets[i].Quality = model.DataQuality{Source: "hardware", ObservedAt: p.Config.ObservedAt, Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}
	}
	return fragment, nil
}
