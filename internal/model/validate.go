package model

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

func NormalizeState(raw string) ServingState {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "SERVING":
		return Serving
	case "SYNCING":
		return Syncing
	case "OFFLINE", "INVALID", "LASTSRV", "WAITING":
		return Offline
	default:
		return Unknown
	}
}

func CanonicalVersion(v string) (string, error) {
	if v != strings.TrimSpace(v) {
		return "", fmt.Errorf("version contains surrounding whitespace")
	}
	if v == "" {
		return "", fmt.Errorf("version is required")
	}
	if len(v) > 1 && v[0] == '0' {
		return "", fmt.Errorf("version %q is not canonical", v)
	}
	for _, r := range v {
		if r < '0' || r > '9' {
			return "", fmt.Errorf("version %q is not an unsigned decimal", v)
		}
	}
	if _, err := strconv.ParseUint(v, 10, 64); err != nil {
		return "", fmt.Errorf("version %q exceeds uint64: %w", v, err)
	}
	return v, nil
}

func (p Policy) Validate() error {
	if p.Name == "" || p.ClusterRef == "" {
		return fmt.Errorf("policy name and clusterRef are required")
	}
	if p.Mode != "observe" && p.Mode != "recommend" {
		return fmt.Errorf("mode %q is not supported; execute is intentionally disabled", p.Mode)
	}
	if p.Guardrails.MinServingTargetsPerChain < 1 {
		return fmt.Errorf("minServingTargetsPerChain must be positive")
	}
	if !finiteRange(p.Guardrails.MaxAffectedChainRatio, 0, 1) {
		return fmt.Errorf("maxAffectedChainRatio must be within [0,1]")
	}
	if !finiteRange(p.Guardrails.MaxProjectedTargetUtilization, 0, 1) {
		return fmt.Errorf("maxProjectedTargetUtilization must be within [0,1]")
	}
	if p.Guardrails.MaxConcurrentRecoveries < 1 {
		return fmt.Errorf("maxConcurrentRecoveries must be positive")
	}
	if p.Guardrails.SnapshotMaxAge <= 0 || p.BaselineWindow <= 0 {
		return fmt.Errorf("snapshotMaxAge and baselineWindow must be positive")
	}
	if !finiteRange(p.ReserveProductionBandwidthPercent, 0, 100) {
		return fmt.Errorf("reserveProductionBandwidthPercent must be within [0,100]")
	}
	validSpread := func(v string) bool { return v == "node" || v == "ssd" || v == "rack" || v == "networkDomain" }
	if !validSpread(p.RequiredSpread) || p.PreferredSpread != "" && !validSpread(p.PreferredSpread) {
		return fmt.Errorf("invalid required or preferred failure domain")
	}
	if err := validateUnique("allowed action", p.Guardrails.AllowedActions, func(s string) string { return s }); err != nil {
		return err
	}
	if len(p.RedistributionModels) == 0 {
		return fmt.Errorf("at least one redistribution model is required")
	}
	if err := validateUnique("redistribution model", p.RedistributionModels, func(s string) string { return s }); err != nil {
		return err
	}
	for _, action := range p.Guardrails.AllowedActions {
		if action != "Recommend" && action != "EmitEvent" {
			return fmt.Errorf("action %q exceeds MVP read-only boundary", action)
		}
	}
	for _, m := range p.RedistributionModels {
		if m != "proportional" && m != "uniform" {
			return fmt.Errorf("unknown redistribution model %q", m)
		}
	}
	return nil
}

func finiteRange(v, min, max float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= min && v <= max
}

func (s *ClusterSnapshot) Validate() error {
	if s == nil {
		return fmt.Errorf("snapshot is nil")
	}
	if s.APIVersion != SnapshotAPIVersion {
		return fmt.Errorf("unsupported snapshot apiVersion %q", s.APIVersion)
	}
	if s.ClusterID == "" || s.ConfigVersion == "" {
		return fmt.Errorf("clusterId and configVersion are required")
	}
	if s.ObservedAt.IsZero() || s.CreatedAt.IsZero() {
		return fmt.Errorf("createdAt and observedAt are required")
	}
	if s.Capabilities.ChunkLevelVerified {
		return fmt.Errorf("chunk-level verification is not available in MVP")
	}
	if err := validateUnique("node", s.Nodes, func(n ServiceNode) string { return n.ID }); err != nil {
		return err
	}
	if err := validateUnique("target", s.Targets, func(t Target) string { return t.ID }); err != nil {
		return err
	}
	if err := validateUnique("chain", s.Chains, func(c Chain) string { return c.ID }); err != nil {
		return err
	}
	if err := validateUnique("chain table", s.ChainTables, func(t ChainTable) string { return t.ID + "@" + t.Version }); err != nil {
		return err
	}
	nodes := make(map[string]struct{}, len(s.Nodes))
	for _, n := range s.Nodes {
		nodes[n.ID] = struct{}{}
	}
	targets := make(map[string]Target, len(s.Targets))
	for _, t := range s.Targets {
		if _, ok := nodes[t.NodeID]; !ok && t.NodeID != "" && t.NodeID != "N/A" {
			return fmt.Errorf("target %q references missing node %q", t.ID, t.NodeID)
		}
		if !t.State.Valid() {
			return fmt.Errorf("target %q has invalid normalized state", t.ID)
		}
		if t.Quality.MappingVersion != StateMappingV1 {
			return fmt.Errorf("target %q has unsupported state mapping %q", t.ID, t.Quality.MappingVersion)
		}
		targets[t.ID] = t
	}
	chains := make(map[string][]string, len(s.Chains))
	for _, c := range s.Chains {
		if _, err := CanonicalVersion(c.Version); err != nil {
			return fmt.Errorf("chain %q: %w", c.ID, err)
		}
		if c.ChunkLevelVerified {
			return fmt.Errorf("chain %q incorrectly claims chunk-level verification", c.ID)
		}
		if len(c.OrderedTargetIDs) == 0 {
			return fmt.Errorf("chain %q has no targets", c.ID)
		}
		seen := map[string]struct{}{}
		for _, id := range c.OrderedTargetIDs {
			if _, ok := targets[id]; !ok {
				return fmt.Errorf("chain %q references missing target %q", c.ID, id)
			}
			if _, ok := seen[id]; ok {
				return fmt.Errorf("chain %q repeats target %q", c.ID, id)
			}
			seen[id] = struct{}{}
		}
		for _, id := range c.PreferredTargetIDs {
			if _, ok := seen[id]; !ok {
				return fmt.Errorf("chain %q has an unknown or repeated preferred target %q", c.ID, id)
			}
			delete(seen, id)
		}
		chains[c.ID] = c.OrderedTargetIDs
	}
	for _, t := range s.ChainTables {
		if strings.TrimSpace(t.ID) == "" || t.ExpectedChains < 0 || t.ExpectedChains > 0 && t.ExpectedChains != len(t.ChainIDs) {
			return fmt.Errorf("invalid chain table identity or chain count")
		}
		if _, err := CanonicalVersion(t.Version); err != nil {
			return fmt.Errorf("chain table %q: %w", t.ID, err)
		}
		if err := validateUnique("table chain", t.ChainIDs, func(s string) string { return s }); err != nil {
			return err
		}
		for _, id := range t.ChainIDs {
			if _, ok := chains[id]; !ok {
				return fmt.Errorf("chain table %q references missing chain %q", t.ID, id)
			}
		}
	}
	type metricKey struct {
		target, chain string
		end           time.Time
	}
	seenMetrics := map[metricKey]bool{}
	for _, m := range s.Metrics {
		key := metricKey{m.TargetID, m.ChainID, m.WindowEnd.UTC()}
		if seenMetrics[key] {
			return fmt.Errorf("ambiguous metric window for target %q chain %q", m.TargetID, m.ChainID)
		}
		seenMetrics[key] = true
		if _, ok := targets[m.TargetID]; !ok {
			return fmt.Errorf("metrics reference missing target %q", m.TargetID)
		}
		if m.ChainID != "" {
			if ids, ok := chains[m.ChainID]; !ok || !slices.Contains(ids, m.TargetID) {
				return fmt.Errorf("metrics reference missing chain membership %q", m.ChainID)
			}
		}
		if err := m.Validate(); err != nil {
			return err
		}
	}
	return validateEvidence(s, targets)
}

func validateUnique[T any](kind string, values []T, id func(T) string) error {
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		key := id(value)
		if strings.TrimSpace(key) == "" {
			return fmt.Errorf("%s has empty ID", kind)
		}
		if _, ok := seen[key]; ok {
			return fmt.Errorf("duplicate %s %q", kind, key)
		}
		seen[key] = struct{}{}
	}
	return nil
}

func (s *ClusterSnapshot) Stale(now time.Time) bool {
	return s.Quality.StaleAfter.IsZero() || !now.Before(s.Quality.StaleAfter)
}

func (s *ClusterSnapshot) SortedChainIDs() []string {
	ids := make([]string, 0, len(s.Chains))
	for _, c := range s.Chains {
		ids = append(ids, c.ID)
	}
	sort.Strings(ids)
	return ids
}

func (m TargetMetrics) Validate() error {
	if m.TargetID == "" || m.WindowStart.IsZero() || !m.WindowEnd.After(m.WindowStart) {
		return fmt.Errorf("metrics for target %q have invalid window", m.TargetID)
	}
	for _, field := range []struct {
		name  string
		value *float64
	}{{"read", m.ReadBPS}, {"write", m.WriteBPS}, {"safeRead", m.SafeReadBPS}, {"safeWrite", m.SafeWriteBPS}, {"backgroundRead", m.BackgroundRead}, {"backgroundWrite", m.BackgroundWrite}} {
		name, value := field.name, field.value
		if value != nil && (*value < 0 || math.IsNaN(*value) || math.IsInf(*value, 0)) {
			return fmt.Errorf("metrics for target %q have invalid %s value", m.TargetID, name)
		}
	}
	return nil
}
