package simulator

import (
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func assess(bundle *model.AnalysisBundle, g, base *graph.Graph) {
	s, p, r := g.Snapshot(), bundle.Input.Policy, bundle.Candidate
	bundle.FeasibleByModel = true
	check := func(dimension, status string, reasons ...string) {
		sort.Strings(reasons)
		reasons = unique(reasons)
		if len(reasons) > 0 {
			bundle.FeasibleByModel = false
			bundle.Limitations = append(bundle.Limitations, reasons...)
		} else if status != "NotApplicable" {
			status = "Pass"
		}
		bundle.Checks = append(bundle.Checks, model.FeasibilityCheck{Dimension: dimension, Status: status, Reasons: reasons})
	}
	age := p.Guardrails.SnapshotMaxAge
	valid := func(q model.DataQuality) bool { return q.UsableAt(s.CreatedAt, age) }
	var snapshot, topology, traffic, recoveries []string
	if !valid(s.Quality) || s.Quality.StaleAfter.IsZero() || s.ObservedAt.After(s.CreatedAt) || s.CreatedAt.Sub(s.ObservedAt) > age || len(s.MissingData) > 0 {
		snapshot = append(snapshot, "snapshot incomplete or stale at capture")
	}
	if s.ConfigChangedDuringCapture || !s.Capabilities.ChainVersionCapture || s.ConfigVersion == "unknown" || s.Capabilities.ConfigVersion != s.ConfigVersion {
		snapshot = append(snapshot, "snapshot configuration or chain versions unconfirmed")
	}
	check("Snapshot", "Unknown", snapshot...)
	if len(s.Chains) == 0 || len(s.ChainTables) == 0 {
		topology = append(topology, "chain or table topology unavailable")
	}
	for _, table := range s.ChainTables {
		if !valid(table.Quality) || len(table.ChainIDs) == 0 {
			topology = append(topology, "chain table evidence incomplete")
		}
	}
	for _, chain := range s.Chains {
		if !valid(chain.Quality) {
			topology = append(topology, "chain evidence incomplete")
			break
		}
	}
	if len(model.UnmeasuredSyncs(s.Targets, s.Recoveries)) > 0 {
		recoveries = append(recoveries, "syncing target lacks recovery task")
	}
	for _, target := range s.Targets {
		if len(g.ChainsForTarget(target.ID)) == 0 {
			continue
		}
		node, ok := g.Node(target.NodeID)
		if node.Rack != "" || p.RequiredSpread == "rack" {
			if _, valid := g.Domain(target.ID, "rack"); !valid {
				topology = append(topology, "ambiguous rack evidence")
			}
		}
		if node.NetworkDomain != "" || p.RequiredSpread == "networkDomain" {
			if _, valid := g.Domain(target.ID, "networkDomain"); !valid {
				topology = append(topology, "ambiguous network domain evidence")
			}
		}
		for _, action := range bundle.Input.Actions {
			if action.Type == model.FailRack || action.Type == model.FailNetworkDomain {
				kind := "rack"
				if action.Type == model.FailNetworkDomain {
					kind = "networkDomain"
				}
				if _, valid := g.Domain(target.ID, kind); !valid {
					topology = append(topology, "failure domain evidence incomplete")
				}
			}
		}
		original, _ := base.Target(target.ID)
		if original.RawPublicState == "" || model.NormalizeState(original.RawPublicState) != original.State || original.State == model.Unknown {
			topology = append(topology, "unconfirmed normalized target state")
		}
		if !ok || node.Status != "HEARTBEAT_CONNECTED" || !valid(node.Quality) || node.ConfigVersion == "" || !valid(target.Quality) || target.State == model.Unknown || target.PhysicalDevice == "" {
			topology = append(topology, "target, device or node evidence incomplete")
		}
	}
	for _, f := range r.Findings {
		if f.ResourceKind == "Chain" && (f.Severity == "critical" || f.Reason == "StateUnknown") {
			topology = append(topology, f.Reason)
		}
	}
	check("Topology", "Blocked", topology...)
	for _, name := range []string{"ManagementPath", "MetadataPath", "DataPath", "ObservabilityPath"} {
		status := "Unknown"
		for _, path := range s.Paths {
			if path.Path == name && valid(path.Quality) && !path.ObservedAt.IsZero() && !path.ObservedAt.After(s.CreatedAt) && s.CreatedAt.Sub(path.ObservedAt) <= age {
				status = path.State
				if name == "DataPath" && status == "Healthy" && path.Quality.Source == "telemetry" && (path.Quality.RawReference != s.Capabilities.TopologyFingerprint || s.ReadProbeMode(p) != "direct") {
					status = "Unknown"
				}
			}
		}
		if status == "Healthy" {
			check(name, "Pass")
		} else if status == "Unknown" || status == "" {
			check(name, "Unknown", name+" health unconfirmed")
		} else {
			check(name, "Blocked", name+" degraded")
		}
	}
	if r.Blast != nil {
		var missing []string
		for _, a := range bundle.Input.Actions {
			kind := failureKind(a.Type)
			if kind == "" {
				continue
			}
			ids, err := base.TargetsForResource(kind, a.ResourceID)
			mapped := false
			for _, id := range ids {
				if len(base.ChainsForTarget(id)) > 0 {
					mapped = true
					break
				}
			}
			if err != nil || !mapped {
				missing = append(missing, "UnmappedFailureResource "+kind+"/"+a.ResourceID)
			}
		}
		check("FailureCoverage", "Unknown", missing...)
		if len(r.Blast.AffectedChainIDs) == 0 {
			check("AffectedChains", "Unknown", "failed resources have no mapped chains")
		} else if float64(len(r.Blast.AffectedChainIDs))/float64(len(s.Chains)) > p.Guardrails.MaxAffectedChainRatio {
			check("AffectedChains", "Blocked", "affected chain ratio exceeds policy")
		} else {
			check("AffectedChains", "Pass")
		}
	} else {
		check("AffectedChains", "NotApplicable")
	}
	validateLoads := func(loads []model.TargetLoad) {
		if len(loads) == 0 {
			traffic = append(traffic, "no projected traffic evidence")
		}
		for _, load := range loads {
			if !load.Utilization.Known {
				traffic = append(traffic, "missing projected read/write or measured capacity")
			} else if load.Hotspot {
				traffic = append(traffic, "projected utilization exceeds policy")
			}
		}
	}
	if r.Redirection == nil {
		validateLoads(r.Loads)
	} else {
		replaced := map[string]bool{}
		for _, id := range r.Blast.FailedTargetIDs {
			replaced[id] = true
		}
		for _, load := range r.Redirection.Models[0].Loads {
			replaced[load.TargetID] = true
		}
		for _, load := range bundle.Baseline.Loads {
			if !replaced[load.TargetID] {
				validateLoads([]model.TargetLoad{load})
			}
		}
		for _, scenario := range r.Redirection.Models {
			validateLoads(scenario.Loads)
			bundle.Limitations = append(bundle.Limitations, scenario.Limitations...)
		}
	}
	check("Traffic", "Blocked", traffic...)
	for _, estimate := range r.Recovery {
		if !estimate.RecoverySeconds.Known || !estimate.EffectiveBandwidth.Known {
			recoveries = append(recoveries, "unknown recovery time or effective bandwidth")
			recoveries = append(recoveries, estimate.Limitations...)
		}
	}
	if len(r.Recovery) == 0 && len(recoveries) == 0 {
		check("Recovery", "NotApplicable")
	} else {
		check("Recovery", "Unknown", recoveries...)
	}
	for _, level := range []model.EvidenceLevel{model.TopologyDerived, model.MetricEstimated} {
		if level == model.TopologyDerived || hasMetricEvidence(r) {
			bundle.EvidenceLevel = append(bundle.EvidenceLevel, level)
		}
	}
}

func hasMetricEvidence(r model.AnalysisResult) bool {
	for _, load := range r.Loads {
		if load.ProjectedReadBPS.Known {
			return true
		}
	}
	if r.Redirection != nil {
		for _, e := range r.Redirection.Evidence {
			if e == model.MetricEstimated {
				return true
			}
		}
	}
	for _, estimate := range r.Recovery {
		if estimate.RecoverySeconds.Known {
			return true
		}
	}
	return false
}
