package snapshot

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
)

type Builder struct {
	Providers      []provider.Provider
	MaxConcurrent  int
	Timeout        time.Duration
	MaxSnapshotAge time.Duration
	Now            func() time.Time
}

func (b Builder) Build(ctx context.Context, clusterID string) (*model.ClusterSnapshot, error) {
	if clusterID == "" || len(b.Providers) == 0 || len(b.Providers) > 16 {
		return nil, fmt.Errorf("at least one provider is required")
	}
	if b.MaxConcurrent <= 0 {
		b.MaxConcurrent = 2
	}
	if b.Timeout <= 0 {
		b.Timeout = 60 * time.Second
	}
	if b.MaxSnapshotAge <= 0 {
		b.MaxSnapshotAge = 90 * time.Second
	}
	if b.Now == nil {
		b.Now = time.Now
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	captureCtx, cancelAll := context.WithTimeout(ctx, b.Timeout)
	defer cancelAll()
	type result struct {
		name     string
		fragment model.Fragment
		err      error
	}
	results := make(chan result, len(b.Providers))
	sem := make(chan struct{}, b.MaxConcurrent)
	var wg sync.WaitGroup
	for _, p := range b.Providers {
		p := p
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-captureCtx.Done():
				results <- result{name: p.Name(), err: captureCtx.Err()}
				return
			}
			collectCtx, cancel := context.WithTimeout(captureCtx, b.Timeout)
			defer cancel()
			fragment, err := p.Collect(collectCtx, model.CollectInput{ClusterID: clusterID})
			results <- result{name: p.Name(), fragment: fragment, err: err}
		}()
	}
	wg.Wait()
	close(results)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ordered := make([]result, 0, len(results))
	for r := range results {
		ordered = append(ordered, r)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].name < ordered[j].name })
	now := b.Now().UTC()
	snapshot := &model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: clusterID, CreatedAt: now, ObservedAt: now, Quality: model.DataQuality{Source: "snapshot-builder", ObservedAt: now, StaleAfter: now.Add(b.MaxSnapshotAge), Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}}
	complete := true
	for _, result := range ordered {
		if result.err != nil {
			if result.name == "admin" {
				return nil, fmt.Errorf("admin collection: %w", result.err)
			}
			complete = false
			snapshot.MissingData = append(snapshot.MissingData, model.MissingData{Source: result.name, Resource: clusterID, Field: "collect", Reason: "provider collection failed"})
			continue
		}
		fragment := result.fragment
		if !fragment.Complete {
			complete = false
			// An unexplained deficit must remain visible even alongside a known outage.
			if len(fragment.Missing) == 0 {
				snapshot.MissingData = append(snapshot.MissingData, model.MissingData{Source: result.name, Resource: clusterID, Field: "complete", Reason: "provider did not confirm coverage", ObservedAt: fragment.ObservedAt})
			}
		}
		if fragment.ObservedAt.IsZero() || fragment.ObservedAt.After(now) {
			complete = false
			snapshot.MissingData = append(snapshot.MissingData, model.MissingData{Source: result.name, Field: "observedAt", Reason: "missing or future timestamp"})
		} else if fragment.ObservedAt.Before(snapshot.ObservedAt) {
			snapshot.ObservedAt = fragment.ObservedAt
		}
		if fragment.Capabilities.ConfigVersion != "" {
			if snapshot.ConfigVersion == "" {
				snapshot.ConfigVersion = fragment.Capabilities.ConfigVersion
				snapshot.Capabilities = fragment.Capabilities
			} else if snapshot.ConfigVersion != fragment.Capabilities.ConfigVersion {
				complete = false
				snapshot.ConfigChangedDuringCapture = true
			}
		}
		for _, missing := range fragment.Missing {
			snapshot.MissingData = append(snapshot.MissingData, missing)
			if missing.Field == "configChangedDuringCapture" {
				snapshot.ConfigChangedDuringCapture = true
			}
		}
		mergeFragment(snapshot, fragment)
	}
	if snapshot.ConfigVersion == "" {
		complete = false
		snapshot.ConfigVersion = "unknown"
		snapshot.ConfigChangedDuringCapture = true
		snapshot.MissingData = append(snapshot.MissingData, model.MissingData{Source: "snapshot-builder", Resource: clusterID, Field: "configVersion", Reason: "no authoritative config version"})
	}
	snapshot.Quality.ObservedAt = snapshot.ObservedAt
	snapshot.Quality.StaleAfter = snapshot.ObservedAt.Add(b.MaxSnapshotAge)
	reconcileEvidence(snapshot)
	if snapshot.Stale(now) {
		snapshot.MissingData = append(snapshot.MissingData, model.MissingData{Source: "snapshot-builder", Field: "observedAt", Reason: "observation expired"})
	}
	complete = complete && len(snapshot.MissingData) == 0 && !snapshot.ConfigChangedDuringCapture
	snapshot.Quality.Complete = complete
	if complete && !snapshot.ConfigChangedDuringCapture {
		snapshot.Quality.Confidence = "TopologyDerived"
	} else {
		snapshot.Quality.Confidence = "Degraded"
	}
	sort.Slice(snapshot.MissingData, func(i, j int) bool {
		if snapshot.MissingData[i].Source != snapshot.MissingData[j].Source {
			return snapshot.MissingData[i].Source < snapshot.MissingData[j].Source
		}
		return snapshot.MissingData[i].Field < snapshot.MissingData[j].Field
	})
	return snapshot, nil
}

func mergeFragment(snapshot *model.ClusterSnapshot, fragment model.Fragment) {
	// The aggregate collector and this snapshot each query the admin plane.
	// A disk reassignment between those captures invalidates all dependencies.
	if pin := fragment.Capabilities.TopologyFingerprint; fragment.Source == "telemetry" && pin != "" && pin != snapshot.Capabilities.TopologyFingerprint {
		conflict(snapshot, fragment.Source, snapshot.ClusterID, "topologyFingerprint")
		snapshot.ConfigChangedDuringCapture = true
		return
	}
	if fragment.Source == "telemetry" && len(fragment.Missing) > 0 {
		storage := make(map[string]bool, len(snapshot.Nodes))
		for _, n := range snapshot.Nodes {
			storage[n.ID] = strings.EqualFold(n.Role, "storage")
		}
		for _, gap := range fragment.Missing {
			if gap.Field == "nodeReport" && (!storage[gap.Resource] || fragment.Capabilities.TopologyFingerprint == "") {
				conflict(snapshot, fragment.Source, gap.Resource, "node")
				return
			}
		}
	}
	if fragment.Source == "admin" {
		snapshot.Nodes = fragment.Nodes
		snapshot.Targets = fragment.Targets
		snapshot.Chains = fragment.Chains
		snapshot.ChainTables = fragment.ChainTables
	} else if len(fragment.Nodes)+len(fragment.Targets) > 0 {
		enrichTopology(snapshot, fragment)
	}
	snapshot.FailureDomains = append(snapshot.FailureDomains, fragment.FailureDomains...)
	mergeMetrics(snapshot, fragment)
	snapshot.Recoveries = append(snapshot.Recoveries, fragment.Recoveries...)
	snapshot.Workloads = append(snapshot.Workloads, fragment.Workloads...)
	paths := map[string]int{}
	for i := range snapshot.Paths {
		paths[snapshot.Paths[i].Path] = i
	}
	for _, path := range fragment.Paths {
		if i, ok := paths[path.Path]; ok && snapshot.Paths[i].State != "Healthy" {
			snapshot.Paths[i] = path
		} else if !ok {
			paths[path.Path] = len(snapshot.Paths)
			snapshot.Paths = append(snapshot.Paths, path)
		}
	}
}
