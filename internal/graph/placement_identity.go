package graph

import (
	"slices"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

// Compare durable identities and placement, excluding heartbeat times, PIDs,
// counters, public states and chain versions. Compare versions separately
// when the caller needs to detect a new revision of the same placement.
func (before *Graph) SamePlacement(after *Graph) bool {
	return before.samePlacement(after, nil)
}

// SameFaultPlacement is for historical traffic analysis only. A stopped node
// may omit enrichment, but its admin routing and disk slot must still match.
func (before *Graph) SameFaultPlacement(after *Graph, stopped map[string]bool) bool {
	if len(stopped) > 0 && !slices.EqualFunc(before.snapshot.FailureDomains, after.snapshot.FailureDomains, func(a, b model.FailureDomain) bool {
		return a.Type == b.Type && a.ID == b.ID && slices.Equal(a.NodeIDs, b.NodeIDs) && slices.Equal(a.DeviceIDs, b.DeviceIDs) && slices.Equal(a.NetworkPaths, b.NetworkPaths)
	}) {
		return false
	}
	return before.samePlacement(after, stopped)
}

func (before *Graph) samePlacement(after *Graph, stopped map[string]bool) bool {
	a, b := before.Snapshot(), after.Snapshot()
	if a.ClusterID != b.ClusterID || a.ConfigVersion != b.ConfigVersion || a.Capabilities.Release != b.Capabilities.Release || len(a.Nodes) != len(b.Nodes) || len(a.Targets) != len(b.Targets) || len(a.Chains) != len(b.Chains) || len(a.ChainTables) != len(b.ChainTables) {
		return false
	}
	for _, n := range a.Nodes {
		v, ok := after.Node(n.ID)
		if !ok || n.Role != v.Role || n.ConfigVersion != v.ConfigVersion || n.TagSetHash != v.TagSetHash || !slices.Equal(n.Tags, v.Tags) || n.Hostname != v.Hostname || n.ReleaseVersion != v.ReleaseVersion {
			return false
		}
		if stopped[n.ID] && v.Rack == "" && v.NetworkDomain == "" {
			continue
		}
		if n.Rack != v.Rack || n.NetworkDomain != v.NetworkDomain {
			return false
		}
	}
	for _, t := range a.Targets {
		v, ok := after.Target(t.ID)
		if !ok || t.NodeID != v.NodeID || (t.DiskIndex == nil) != (v.DiskIndex == nil) || t.DiskIndex != nil && *t.DiskIndex != *v.DiskIndex {
			return false
		}
		if stopped[t.NodeID] && v.PhysicalDevice == "" {
			if t.DiskIndex == nil || *t.DiskIndex < 0 || v.State != model.Offline {
				return false
			}
			continue
		}
		if t.PhysicalDevice != v.PhysicalDevice || !slices.Equal(before.targetDomains[t.ID], after.targetDomains[t.ID]) {
			return false
		}
	}
	for _, c := range a.Chains {
		v, ok := after.Chain(c.ID)
		if !ok || !slices.Equal(c.OrderedTargetIDs, v.OrderedTargetIDs) || !slices.Equal(c.PreferredTargetIDs, v.PreferredTargetIDs) {
			return false
		}
	}
	tables := map[[2]string]model.ChainTable{}
	for _, t := range b.ChainTables {
		tables[[2]string{t.ID, t.Version}] = t
	}
	for _, t := range a.ChainTables {
		v, ok := tables[[2]string{t.ID, t.Version}]
		if !ok || t.ExpectedChains != v.ExpectedChains || !slices.Equal(t.ChainIDs, v.ChainIDs) {
			return false
		}
	}
	return true
}
