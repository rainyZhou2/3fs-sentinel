package main

import (
	"context"
	"strconv"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type shape struct{ Nodes, Chains, Workloads int }

const disksPerNode = 16
const targetsPerDisk = 6
const targetsPerNode = disksPerNode * targetsPerDisk

func (shape) Name() string { return "admin" }
func (shape) Capabilities(ctx context.Context) (model.CapabilitySet, error) {
	return model.CapabilitySet{ChainVersionCapture: true, ConfigVersion: "1"}, ctx.Err()
}
func epoch() time.Time { return time.Unix(1700000000, 0).UTC() }
func (d shape) Collect(ctx context.Context, _ model.CollectInput) (model.Fragment, error) {
	now := epoch()
	caps, err := d.Capabilities(ctx)
	if err != nil {
		return model.Fragment{}, err
	}
	q := model.DataQuality{Source: "synthetic", ObservedAt: now, Complete: true, MappingVersion: model.StateMappingV1, Confidence: "TopologyDerived"}
	n := d.Nodes * targetsPerNode
	f := model.Fragment{Source: d.Name(), Complete: true, Capabilities: caps, ObservedAt: now, Nodes: make([]model.ServiceNode, d.Nodes), Targets: make([]model.Target, n), Chains: make([]model.Chain, d.Chains), Metrics: make([]model.TargetMetrics, n), Workloads: make([]model.WorkloadRecord, d.Workloads)}
	for i := range f.Nodes {
		id := strconv.Itoa(i)
		f.Nodes[i] = model.ServiceNode{ID: id, ConfigVersion: "1", Role: "Storage", Status: "HEARTBEAT_CONNECTED", Rack: id, Quality: q}
	}
	counts := make([]float64, n)
	zero, capacity, one := 0.0, 10000.0, 1.0
	for i := range f.Targets {
		id := strconv.Itoa(i)
		f.Targets[i] = model.Target{ID: id, NodeID: f.Nodes[i/targetsPerNode].ID, PhysicalDevice: strconv.Itoa(i / targetsPerDisk), State: model.Serving, RawPublicState: "SERVING", RawLocalState: "SERVING", Quality: q}
		f.Metrics[i] = model.TargetMetrics{TargetID: id, WindowStart: now.Add(-30 * time.Minute), WindowEnd: now, Aggregation: "mean", SchemaVersion: "1", ReadBPS: &counts[i], WriteBPS: &counts[i], SafeReadBPS: &capacity, SafeWriteBPS: &capacity, BackgroundRead: &zero, BackgroundWrite: &zero, Quality: q}
	}
	tableCount := min(d.Chains, 100)
	f.ChainTables = make([]model.ChainTable, tableCount)
	for i := range f.ChainTables {
		f.ChainTables[i] = model.ChainTable{ID: strconv.Itoa(i), Version: "1", Quality: q}
	}
	for i := range f.Chains {
		if i%1024 == 0 && ctx.Err() != nil {
			return model.Fragment{}, ctx.Err()
		}
		chain := model.Chain{ID: strconv.Itoa(i), Version: "1", OrderedTargetIDs: make([]string, 3), Quality: q}
		var targets [3]int
		affected := false
		for pos := range targets {
			node := (i + pos) % d.Nodes
			idx := node*targetsPerNode + (i/d.Nodes+pos*17)%targetsPerNode
			targets[pos] = idx
			counts[idx]++
			chain.OrderedTargetIDs[pos] = f.Targets[idx].ID
			affected = affected || node == 0
		}
		if affected {
			for _, idx := range targets {
				m := f.Metrics[idx]
				m.ChainID = chain.ID
				m.ReadBPS = &one
				m.WriteBPS = &one
				m.BackgroundRead = nil
				m.BackgroundWrite = nil
				m.SafeReadBPS = nil
				m.SafeWriteBPS = nil
				f.Metrics = append(f.Metrics, m)
			}
		}
		f.Chains[i] = chain
		table := &f.ChainTables[i%tableCount]
		table.ChainIDs = append(table.ChainIDs, chain.ID)
	}
	for i := range f.Workloads {
		f.Workloads[i] = model.WorkloadRecord{ID: strconv.Itoa(i), Kind: "Checkpoint", MappingTrusted: true, ChainTableID: f.ChainTables[i%tableCount].ID, WindowStart: now.Add(-time.Minute), WindowEnd: now, Quality: q, SLOBreached: model.ObservedSLO(i%100 == 0)}
	}
	for _, path := range []string{"ManagementPath", "MetadataPath", "DataPath", "ObservabilityPath"} {
		f.Paths = append(f.Paths, model.PathHealth{Path: path, State: "Healthy", ObservedAt: now, Quality: q})
	}
	return f, nil
}
