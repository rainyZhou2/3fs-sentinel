package history

import (
	"cmp"
	"slices"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type DeviceLocation struct {
	Node   string `json:"nodeId"`
	Slot   *int64 `json:"diskIndex"`
	Device string `json:"deviceId,omitempty"`
}

type DeviceDifference struct {
	Target string          `json:"targetId"`
	Reason string          `json:"reason"`
	Before *DeviceLocation `json:"before,omitempty"`
	After  *DeviceLocation `json:"after,omitempty"`
}

func location(t model.Target) *DeviceLocation {
	return &DeviceLocation{Node: t.NodeID, Slot: t.DiskIndex, Device: t.PhysicalDevice}
}

// Targets may share a slot. A single device attributed to different slots,
// or distinct devices sharing a slot, cannot establish independent disks.
func (o *Observation) compareDevices(previous, current *graph.Graph, opts Options) {
	type slot struct {
		node  string
		index int64
	}
	ids := map[string]bool{}
	byDevice := map[string]slot{}
	bySlot := map[slot]string{}
	conflicts := map[string]bool{}
	ambiguous := map[slot]bool{}
	for _, t := range current.Snapshot().Targets {
		ids[t.ID] = true
		if t.DiskIndex == nil || *t.DiskIndex < 0 || t.PhysicalDevice == "" {
			continue
		}
		key := slot{t.NodeID, *t.DiskIndex}
		if prior, ok := byDevice[t.PhysicalDevice]; ok && prior != key {
			conflicts[t.PhysicalDevice] = true
		}
		if prior, ok := bySlot[key]; ok && prior != t.PhysicalDevice {
			ambiguous[key] = true
		}
		byDevice[t.PhysicalDevice], bySlot[key] = key, t.PhysicalDevice
	}
	if previous != nil {
		for _, t := range previous.Snapshot().Targets {
			ids[t.ID] = true
		}
	}
	keys := make([]string, 0, len(ids))
	for id := range ids {
		keys = append(keys, id)
	}
	slices.SortFunc(keys, cmp.Compare[string])
	for _, id := range keys {
		var a model.Target
		var found bool
		if previous != nil {
			a, found = previous.Target(id)
		}
		b, ok := current.Target(id)
		reason := ""
		switch {
		case !ok:
			reason = "TargetRemoved"
		case b.DiskIndex == nil || *b.DiskIndex < 0 || b.PhysicalDevice == "":
			reason = "MappingUnknown"
		case conflicts[b.PhysicalDevice] || ambiguous[slot{b.NodeID, *b.DiskIndex}]:
			reason = "AmbiguousDevicePath"
		case previous == nil:
			continue
		case !found:
			reason = "TargetAdded"
		case a.NodeID != b.NodeID || a.DiskIndex == nil || *a.DiskIndex != *b.DiskIndex:
			reason = "SlotChanged"
		case a.PhysicalDevice != b.PhysicalDevice:
			reason = "DeviceIdentityChanged"
		default:
			continue
		}
		if o.DeviceDifferenceCount >= opts.Offset && len(o.DeviceDifferences) < opts.Limit {
			row := DeviceDifference{Target: id, Reason: reason}
			if found {
				row.Before = location(a)
			}
			if ok {
				row.After = location(b)
			}
			o.DeviceDifferences = append(o.DeviceDifferences, row)
		}
		o.DeviceDifferenceCount++
	}
}
