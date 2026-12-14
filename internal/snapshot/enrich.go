package snapshot

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"time"
)

func conflict(s *model.ClusterSnapshot, source, id, field string) {
	s.MissingData = append(s.MissingData, model.MissingData{Resource: id, Source: source, Field: field, Reason: "observation does not match authoritative data"})
}

func enrichTopology(s *model.ClusterSnapshot, f model.Fragment) {
	nodes := map[string]*model.ServiceNode{}
	for i := range s.Nodes {
		n := &s.Nodes[i]
		nodes[n.ID] = n
	}
	for _, n := range f.Nodes {
		old := nodes[n.ID]
		if old == nil || old.Rack != "" && old.Rack != n.Rack || old.NetworkDomain != "" && old.NetworkDomain != n.NetworkDomain {
			conflict(s, f.Source, n.ID, "node")
			continue
		}
		old.Rack, old.NetworkDomain = n.Rack, n.NetworkDomain
	}
	targets := map[string]*model.Target{}
	for i := range s.Targets {
		t := &s.Targets[i]
		targets[t.ID] = t
	}
	for _, t := range f.Targets {
		old := targets[t.ID]
		if old == nil || t.NodeID != "" && old.NodeID != t.NodeID || old.PhysicalDevice != "" && old.PhysicalDevice != t.PhysicalDevice || t.State != "" && old.State != t.State {
			conflict(s, f.Source, t.ID, "target")
			continue
		}
		old.PhysicalDevice = t.PhysicalDevice
	}
}

func mergeMetrics(s *model.ClusterSnapshot, f model.Fragment) {
	if len(f.Metrics) == 0 {
		return
	}
	type key struct {
		target, chain string
		end           time.Time
	}
	index := map[key]int{}
	id := func(m model.TargetMetrics) key {
		return key{m.TargetID, m.ChainID, m.WindowEnd.UTC()}
	}
	for i, m := range s.Metrics {
		index[id(m)] = i
	}
	for _, m := range f.Metrics {
		k := id(m)
		i, ok := index[k]
		if !ok {
			index[k] = len(s.Metrics)
			s.Metrics = append(s.Metrics, m)
			continue
		}
		prev := &s.Metrics[i]
		if !m.Aligned(*prev) || !m.Quality.Complete || !combineFields(prev, m) {
			conflict(s, f.Source, m.TargetID, "metricWindow")
			prev.Quality.Complete = false
			continue
		}
		prev.Quality.Include(m.Quality, s.CreatedAt)
	}
}

func combineFields(dst *model.TargetMetrics, src model.TargetMetrics) bool {
	fields := [...]struct {
		dest  **float64
		value *float64
	}{
		{&dst.ReadBPS, src.ReadBPS}, {&dst.WriteBPS, src.WriteBPS},
		{&dst.SafeReadBPS, src.SafeReadBPS}, {&dst.SafeWriteBPS, src.SafeWriteBPS},
		{&dst.BackgroundRead, src.BackgroundRead}, {&dst.BackgroundWrite, src.BackgroundWrite},
	}
	for _, field := range fields {
		if field.value != nil && *field.dest != nil {
			return false
		}
	}
	for _, field := range fields {
		if field.value != nil {
			*field.dest = field.value
		}
	}
	return true
}
