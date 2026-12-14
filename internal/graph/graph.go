package graph

import (
	"fmt"
	"sort"
	"strings"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Graph struct {
	snapshot      *model.ClusterSnapshot
	nodes         map[string]model.ServiceNode
	targets       map[string]model.Target
	chains        map[string]model.Chain
	tables        map[string]model.ChainTable
	targetChains  map[string][]string
	nodeTargets   map[string][]string
	deviceTargets map[string][]string
	tableChains   map[string][]string
	chainTables   map[string][]string
	targetDomains map[string][]string
	domainTargets map[string][]string
	metrics       map[string][]model.TargetMetrics
	metricIssues  map[string]string
	rejected      map[string][]measurementContract
}

func Build(s *model.ClusterSnapshot) (*Graph, error) {
	if err := s.Validate(); err != nil {
		return nil, fmt.Errorf("build graph: %w", err)
	}
	g := &Graph{
		snapshot: s, nodes: map[string]model.ServiceNode{}, targets: map[string]model.Target{},
		chains: map[string]model.Chain{}, tables: map[string]model.ChainTable{},
		targetChains: map[string][]string{}, nodeTargets: map[string][]string{},
		deviceTargets: map[string][]string{}, tableChains: map[string][]string{},
		chainTables: map[string][]string{}, targetDomains: map[string][]string{}, domainTargets: map[string][]string{},
		metrics: map[string][]model.TargetMetrics{}, metricIssues: map[string]string{},
	}
	for _, n := range s.Nodes {
		g.nodes[n.ID] = n
	}
	for _, t := range s.Targets {
		g.targets[t.ID] = t
		g.nodeTargets[t.NodeID] = append(g.nodeTargets[t.NodeID], t.ID)
		if t.PhysicalDevice != "" {
			g.deviceTargets[t.PhysicalDevice] = append(g.deviceTargets[t.PhysicalDevice], t.ID)
		}
		var domains []string
		if t.NodeID != "" && t.NodeID != "N/A" {
			domains = append(domains, "node/"+t.NodeID)
		}
		if t.PhysicalDevice != "" {
			domains = append(domains, "ssd/"+t.PhysicalDevice)
		}
		if n, ok := g.nodes[t.NodeID]; ok {
			if n.Rack != "" {
				domains = append(domains, "rack/"+n.Rack)
			}
			if n.NetworkDomain != "" {
				domains = append(domains, "networkDomain/"+n.NetworkDomain)
			}
		}
		g.targetDomains[t.ID] = uniqueSorted(domains)
	}
	for _, c := range s.Chains {
		g.chains[c.ID] = c
		for _, targetID := range c.OrderedTargetIDs {
			g.targetChains[targetID] = append(g.targetChains[targetID], c.ID)
		}
	}
	for _, t := range s.ChainTables {
		key := tableKey(t.ID, t.Version)
		g.tables[key] = t
		g.tableChains[key] = append([]string(nil), t.ChainIDs...)
		for _, chainID := range t.ChainIDs {
			g.chainTables[chainID] = append(g.chainTables[chainID], key)
		}
	}
	for _, m := range s.Metrics {
		g.metrics[m.TargetID] = append(g.metrics[m.TargetID], m)
	}
	for targetID := range g.metrics {
		rows, reason := model.ReconcileTraffic(g.metrics[targetID], len(g.targetChains[targetID]), s.CreatedAt)
		if reason != "" {
			g.metricIssues[targetID] = reason
			g.retainRejectedContract(targetID)
		}
		g.metrics[targetID] = rows
	}
	for _, domain := range s.FailureDomains {
		if err := domain.ValidateGroup(); err != nil {
			return nil, err
		}
		for _, nodeID := range domain.NodeIDs {
			if _, ok := g.nodes[nodeID]; !ok {
				return nil, fmt.Errorf("unknown failure domain node %q", nodeID)
			}
			for _, targetID := range g.nodeTargets[nodeID] {
				g.targetDomains[targetID] = uniqueSorted(append(g.targetDomains[targetID], domainKind(domain.Type)+"/"+domain.ID))
			}
		}
		for _, deviceID := range domain.DeviceIDs {
			if len(g.deviceTargets[deviceID]) == 0 {
				return nil, fmt.Errorf("unknown failure domain device %q", deviceID)
			}
			for _, targetID := range g.deviceTargets[deviceID] {
				g.targetDomains[targetID] = uniqueSorted(append(g.targetDomains[targetID], domainKind(domain.Type)+"/"+domain.ID))
			}
		}
	}
	for targetID, domains := range g.targetDomains {
		for _, domain := range domains {
			g.domainTargets[domain] = append(g.domainTargets[domain], targetID)
		}
	}
	for key := range g.domainTargets {
		sort.Strings(g.domainTargets[key])
	}
	for key := range g.targetChains {
		sort.Strings(g.targetChains[key])
	}
	for key := range g.nodeTargets {
		sort.Strings(g.nodeTargets[key])
	}
	for key := range g.deviceTargets {
		sort.Strings(g.deviceTargets[key])
	}
	for key := range g.chainTables {
		sort.Strings(g.chainTables[key])
	}
	return g, nil
}

func tableKey(id, version string) string { return id + "@" + version }

func uniqueSorted(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func (g *Graph) Snapshot() *model.ClusterSnapshot         { return g.snapshot }
func (g *Graph) Node(id string) (model.ServiceNode, bool) { v, ok := g.nodes[id]; return v, ok }
func (g *Graph) Target(id string) (model.Target, bool)    { v, ok := g.targets[id]; return v, ok }
func (g *Graph) Chain(id string) (model.Chain, bool)      { v, ok := g.chains[id]; return v, ok }
func (g *Graph) ChainsForTarget(id string) []string {
	return append([]string(nil), g.targetChains[id]...)
}
func (g *Graph) TablesForChain(id string) []string {
	return append([]string(nil), g.chainTables[id]...)
}
func (g *Graph) DomainsForTarget(id string) []string {
	return append([]string(nil), g.targetDomains[id]...)
}
func (g *Graph) MetricIssue(targetID string) string { return g.metricIssues[targetID] }

func (g *Graph) MetricsForTarget(id string) (model.TargetMetrics, bool) {
	rows := g.metrics[id]
	if len(rows) == 0 {
		return model.TargetMetrics{}, false
	}
	return rows[0], true
}

func (g *Graph) MetricsForChainTarget(chainID, targetID string) (model.TargetMetrics, bool) {
	rows := g.metrics[targetID]
	if len(rows) == 1 && len(g.targetChains[targetID]) == 1 && g.targetChains[targetID][0] == chainID {
		return rows[0], true
	}
	i := sort.Search(len(rows), func(i int) bool { return rows[i].ChainID >= chainID })
	if i < len(rows) && rows[i].ChainID == chainID && chainID != "" {
		return rows[i], true
	}
	return model.TargetMetrics{}, false
}

func domainKind(kind string) string {
	switch kind {
	case "SSD", "PhysicalDevice":
		return "ssd"
	case "Node":
		return "node"
	case "Rack":
		return "rack"
	case "NetworkDomain":
		return "networkDomain"
	}
	return kind
}

func (g *Graph) TargetsForResource(kind, id string) ([]string, error) {
	var targets []string
	switch k := domainKind(kind); k {
	case "node":
		if _, known := g.nodes[id]; known && id != "N/A" {
			targets = g.nodeTargets[id]
		}
	case "ssd":
		targets = g.deviceTargets[id]
	default:
		targets = g.domainTargets[k+"/"+id]
	}
	if id == "" || len(targets) == 0 {
		return nil, fmt.Errorf("resource %s/%s does not contain any target", kind, id)
	}
	return append([]string(nil), targets...), nil
}

func (g *Graph) Domain(id, kind string) (string, bool) {
	value := ""
	prefix := kind + "/"
	for _, domain := range g.targetDomains[id] {
		if strings.HasPrefix(domain, prefix) {
			if value != "" {
				return "", false
			}
			value = strings.TrimPrefix(domain, prefix)
		}
	}
	return value, value != ""
}

func (g *Graph) Spread(ids []string, kind string) bool {
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		value, ok := g.Domain(id, kind)
		if !ok || seen[value] {
			return false
		}
		seen[value] = true
	}
	return true
}
