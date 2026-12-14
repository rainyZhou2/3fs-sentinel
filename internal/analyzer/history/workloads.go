package history

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer"
	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Job struct {
	ID             string    `json:"id"`
	Kind           string    `json:"kind"`
	ChainTableID   string    `json:"chainTableId,omitempty"`
	TableVersion   string    `json:"tableVersion,omitempty"`
	WindowStart    time.Time `json:"windowStart"`
	WindowEnd      time.Time `json:"windowEnd"`
	Mapping        string    `json:"mapping"`
	Reason         string    `json:"reason,omitempty"`
	SLOBreached    *bool     `json:"sloBreached,omitempty"`
	ObservedP99MS  *float64  `json:"observedP99Ms,omitempty"`
	CoOccurrence   string    `json:"coOccurrence"`
	Exposure       string    `json:"exposure"`
	AffectedChains *int      `json:"affectedChains,omitempty"`
	Causality      string    `json:"causality"`
}

type observedTable struct {
	version    string
	start, end time.Time
	ambiguous  bool
	affected   int
}

// The existing SLO correlation traverses one mapped table per breached
// workload. Limit that expansion before invoking the shared analyzer.
func checkWorkloadBudget(s *model.ClusterSnapshot) error {
	if len(s.Workloads) > 50000 {
		return fmt.Errorf("workload count exceeds 50000")
	}
	if len(s.Workloads) == 0 {
		return nil
	}
	width := map[string]int{}
	for _, c := range s.Chains {
		width[c.ID] = len(c.OrderedTargetIDs)
	}
	positions := map[string]int64{}
	for _, t := range s.ChainTables {
		for _, id := range t.ChainIDs {
			positions[t.ID] += int64(width[id])
		}
	}
	left := int64(2_000_000)
	for _, w := range s.Workloads {
		if !validLabels(w.ID, w.Kind, w.ChainTableID) {
			return fmt.Errorf("invalid workload labels")
		}
		if w.SLOBreached && w.MappingTrusted {
			left -= positions[w.ChainTableID]
			if left < 0 {
				return fmt.Errorf("workload correlation exceeds position budget")
			}
		}
	}
	return nil
}

func (o *Observation) jobs(ctx context.Context, g *graph.Graph, p model.Policy, links []model.WorkloadFinding, opts Options) error {
	s := g.Snapshot()
	affected := map[string]bool{}
	o.ExposureStatus = "NotRequested"
	if opts.NodeID != "" {
		o.ExposureStatus = "NodeNotMapped"
		if _, err := g.TargetsForResource("Node", opts.NodeID); err == nil {
			blast, err := analyzer.Blast(ctx, g, p, "Node", opts.NodeID)
			if err != nil {
				return err
			}
			o.ExposureStatus = "Projected"
			for _, id := range blast.AffectedChainIDs {
				affected[id] = true
			}
		}
	}
	tables := map[string]observedTable{}
	for _, t := range s.ChainTables {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, exists := tables[t.ID]
		row := observedTable{version: t.Version, start: t.Quality.ObservedAt, end: t.Quality.ObservedAt, ambiguous: exists}
		for _, id := range t.ChainIDs {
			c, _ := g.Chain(id)
			if at := c.Quality.ObservedAt; at.Before(row.start) {
				row.start = at
			} else if at.After(row.end) {
				row.end = at
			}
			if affected[id] {
				row.affected++
			}
		}
		tables[t.ID] = row
	}
	overlap := map[string]bool{}
	for _, link := range links {
		overlap[link.WorkloadID] = len(link.FindingIDs) > 0
	}
	ordered := slices.Clone(s.Workloads)
	slices.SortFunc(ordered, func(a, b model.WorkloadRecord) int { return cmp.Compare(a.ID, b.ID) })
	o.WorkloadCount = len(ordered)
	o.Workloads = []Job{}
	age := p.Guardrails.SnapshotMaxAge
	mappingValid := !slices.Contains(o.MissingReasons, "UnconfirmedPlacement")
	for _, w := range ordered {
		if err := ctx.Err(); err != nil {
			return err
		}
		job := Job{ID: w.ID, Kind: w.Kind, WindowStart: w.WindowStart, WindowEnd: w.WindowEnd, Mapping: "MappingUnknown", Exposure: "NotRequested", CoOccurrence: "Unknown", Causality: "Unknown"}
		if opts.NodeID != "" {
			job.Exposure = "Unknown"
		}
		t, found := tables[w.ChainTableID]
		if !w.Quality.UsableAt(s.CreatedAt, age) || w.WindowEnd.After(w.Quality.ObservedAt) || s.CreatedAt.Sub(w.WindowEnd) > age {
			job.Reason = "InvalidWorkloadWindow"
		} else {
			job.SLOBreached = &w.SLOBreached
			if w.ObservedP99MS != nil {
				p99 := *w.ObservedP99MS
				job.ObservedP99MS = &p99
			}
			switch {
			case !w.MappingTrusted || w.ChainTableID == "":
				job.Reason = "UntrustedMapping"
			case !found:
				job.Reason = "MissingTable"
			case t.ambiguous:
				job.Reason = "AmbiguousTableVersion"
			case !mappingValid:
				job.Reason = "UnconfirmedPlacement"
			case t.start.Before(w.WindowStart) || t.end.After(w.WindowEnd):
				job.Reason = "MappingWindowMismatch"
			default:
				job.Mapping, job.ChainTableID, job.TableVersion = "Trusted", w.ChainTableID, t.version
				switch {
				case !w.SLOBreached:
					job.CoOccurrence = "NoBreach"
				case o.Complete && overlap[w.ID]:
					job.CoOccurrence = "Observed"
				case o.Complete:
					job.CoOccurrence = "NoOverlap"
				}
				if o.ExposureStatus == "Projected" {
					count := t.affected
					job.AffectedChains = &count
					job.Exposure = "NotExposed"
					if count != 0 {
						job.Exposure = "Exposed"
						o.AffectedWorkloads++
					}
				} else if opts.NodeID != "" {
					job.Reason = "NodeNotMapped"
				}
			}
		}
		if job.Mapping != "Trusted" {
			o.UnknownMappings++
		}
		if opts.WorkloadID != "" && w.ID != opts.WorkloadID || opts.AffectedOnly && job.Exposure != "Exposed" {
			continue
		}
		if o.WorkloadTotal >= opts.Offset && len(o.Workloads) < opts.Limit {
			o.Workloads = append(o.Workloads, job)
		}
		o.WorkloadTotal++
	}
	if next := opts.Offset + len(o.Workloads); next < o.WorkloadTotal {
		o.NextOffset = next
	}
	switch {
	case o.WorkloadCount == 0:
		o.WorkloadStatus = "Unavailable"
	case o.UnknownMappings > 0:
		o.WorkloadStatus = "Partial"
	default:
		o.WorkloadStatus = "Mapped"
	}
	return nil
}
