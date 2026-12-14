package provider

import (
	"context"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Provider interface {
	Name() string
	Capabilities(context.Context) (model.CapabilitySet, error)
	Collect(context.Context, model.CollectInput) (model.Fragment, error)
}
