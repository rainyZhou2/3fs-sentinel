package calibration

import (
	"cmp"
	"context"
	"slices"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

// Keep the management fingerprint unchanged. Physical enrichment is bound
// to the forecast, since a stopped node may omit it after the event.
func (t *Trial) BindQuality(ctx context.Context, base, post *graph.Graph) error {
	placement, err := placementHash(ctx, base.Snapshot())
	if err != nil {
		return err
	}
	before, err := base.MeasurementHash(ctx)
	if err != nil {
		return err
	}
	after, err := post.MeasurementHash(ctx)
	if err != nil {
		return err
	}
	measurement, err := model.CanonicalHash([2]string{before, after})
	if err != nil {
		return err
	}
	t.PlacementHash, t.MeasurementHash = placement, measurement
	return nil
}

func placementHash(ctx context.Context, s *model.ClusterSnapshot) (string, error) {
	type node struct {
		ID, Hostname, Rack, NetworkDomain string
		Tags                              []string
	}
	type target struct {
		ID, Node, Device string
		Disk             *int64
	}
	var identity struct {
		Nodes   []node
		Targets []target
		Domains []model.FailureDomain
	}
	sorted := func(values []string) []string {
		v := append([]string(nil), values...)
		slices.Sort(v)
		return v
	}
	for _, n := range s.Nodes {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		identity.Nodes = append(identity.Nodes, node{n.ID, n.Hostname, n.Rack, n.NetworkDomain, sorted(n.Tags)})
	}
	for _, t := range s.Targets {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		identity.Targets = append(identity.Targets, target{t.ID, t.NodeID, t.PhysicalDevice, t.DiskIndex})
	}
	for _, d := range s.FailureDomains {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		d.NodeIDs, d.DeviceIDs, d.NetworkPaths = sorted(d.NodeIDs), sorted(d.DeviceIDs), sorted(d.NetworkPaths)
		identity.Domains = append(identity.Domains, d)
	}
	slices.SortFunc(identity.Nodes, func(a, b node) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(identity.Targets, func(a, b target) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(identity.Domains, func(a, b model.FailureDomain) int {
		return cmp.Or(cmp.Compare(a.Type, b.Type), cmp.Compare(a.ID, b.ID))
	})
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return model.CanonicalHash(identity)
}
