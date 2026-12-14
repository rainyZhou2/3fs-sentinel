package model

import (
	"slices"
	"time"
)

const ProgressSource = "telemetry-progress-v1"

type RecoveryEvidence struct {
	Source         string    `json:"source"`
	ChainID        string    `json:"chainId"`
	ChainVersion   string    `json:"chainVersion"`
	ObservedAt     time.Time `json:"observedAt"`
	WindowStart    time.Time `json:"windowStart"`
	WindowEnd      time.Time `json:"windowEnd"`
	TotalBytes     *uint64   `json:"totalBytes,omitempty"`
	CompletedBytes *uint64   `json:"completedBytes,omitempty"`
}

func (e RecoveryEvidence) Remaining() *uint64 {
	if e.TotalBytes == nil || e.CompletedBytes == nil || *e.CompletedBytes > *e.TotalBytes {
		return nil
	}
	remaining := *e.TotalBytes - *e.CompletedBytes
	return &remaining
}

// A running sync is meaningful only for the observed chain generation. A
// state transition or replacement during collection invalidates the binding.
func (e RecoveryEvidence) Matches(chain Chain, src, dst Target) bool {
	return e.Source == ProgressSource && e.ChainID == chain.ID && e.ChainVersion == chain.Version &&
		src.State == Serving && dst.State == Syncing && slices.Contains(chain.OrderedTargetIDs, src.ID) && slices.Contains(chain.OrderedTargetIDs, dst.ID)
}

func UnmeasuredSyncs(targets []Target, tasks []RecoveryTask) []string {
	measured := map[string]bool{}
	for _, task := range tasks {
		measured[task.DestinationTargetID] = true
	}
	var missing []string
	for _, t := range targets {
		if t.State == Syncing && !measured[t.ID] {
			missing = append(missing, t.ID)
		}
	}
	return missing
}

func (e RecoveryEvidence) validFor(task RecoveryTask) bool {
	if _, err := CanonicalVersion(e.ChainVersion); err != nil || e.Source != ProgressSource || e.ChainID == "" || task.NetworkPathID == "" || e.ObservedAt.IsZero() {
		return false
	}
	if e.TotalBytes != nil && e.CompletedBytes != nil && *e.CompletedBytes > *e.TotalBytes {
		return false
	}
	if !e.WindowStart.IsZero() || !e.WindowEnd.IsZero() || task.NetworkCapacityBPS.Known || task.NetworkProductionBPS != nil {
		if e.WindowStart.IsZero() || !e.WindowEnd.After(e.WindowStart) || e.WindowEnd.After(e.ObservedAt) {
			return false
		}
	}
	pending := e.Remaining()
	return pending == nil && task.PendingSyncBytes == nil || pending != nil && task.PendingSyncBytes != nil && *pending == *task.PendingSyncBytes
}
