package aiworkload

import (
	"context"
	"fmt"
	strict "sigs.k8s.io/json"

	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Provider struct{ Records []model.WorkloadRecord }

func Parse(data []byte) (Provider, error) {
	var records []model.WorkloadRecord
	if issues, err := strict.UnmarshalStrict(data, &records); err != nil || len(issues) > 0 {
		return Provider{}, fmt.Errorf("invalid aiworkload configuration")
	}
	return Provider{Records: records}, Validate(records)
}
func Validate(records []model.WorkloadRecord) error {
	seen := map[string]bool{}
	for _, r := range records {
		if r.ID == "" || seen[r.ID] || r.Kind == "" || r.WindowStart.IsZero() || !r.WindowEnd.After(r.WindowStart) || r.MappingTrusted != (r.ChainTableID != "") || r.ObservedP99MS != nil && *r.ObservedP99MS < 0 {
			return fmt.Errorf("invalid or ambiguous workload observation")
		}
		seen[r.ID] = true
	}
	return nil
}
func (p Provider) Name() string { return "aiworkload" }
func (p Provider) Capabilities(context.Context) (model.CapabilitySet, error) {
	return model.CapabilitySet{}, nil
}
func (p Provider) Collect(ctx context.Context, input model.CollectInput) (model.Fragment, error) {
	if err := ctx.Err(); err != nil {
		return model.Fragment{}, err
	}
	return model.Fragment{Source: "aiworkload", ObservedAt: latest(p.Records), Complete: true, Workloads: p.Records}, nil
}
func latest(records []model.WorkloadRecord) (result time.Time) {
	for _, record := range records {
		if record.WindowEnd.After(result) {
			result = record.WindowEnd
		}
	}
	return
}
