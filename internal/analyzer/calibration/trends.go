package calibration

import (
	"cmp"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type QualitySample struct {
	ID          string             `json:"id"`
	Event       time.Time          `json:"eventAt"`
	Models      []ModelError       `json:"models"`
	MAESpread   *float64           `json:"maeSpreadBps,omitempty"`
	Change      map[string]float64 `json:"maeChangeBps,omitempty"`
	Limitations []string           `json:"limitations,omitempty"`
}

type QualitySeries struct {
	PlacementHash   string           `json:"placementHash,omitempty"`
	MeasurementHash string           `json:"measurementHash,omitempty"`
	Kind            model.ActionType `json:"kind"`
	Resource        string           `json:"resourceId"`
	Workload        string           `json:"workload"`
	Topology        string           `json:"topologyFingerprint,omitempty"`
	Config          string           `json:"configVersion"`
	Blocked         bool             `json:"blockedByModel"`
	Verified        bool             `json:"precommitVerified"`
	Scored          int              `json:"scored"`
	Unscored        int              `json:"unscored"`
	Events          []QualitySample  `json:"events"`
}

// Historical differences are descriptive only. Never bridge an unscored
// event or pool different placement, trust or forecast decisions.
func qualitySeries(trials []Trial) []QualitySeries {
	ordered := slices.Clone(trials)
	slices.SortFunc(ordered, func(a, b Trial) int {
		if c := a.EventAt.Compare(b.EventAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	type key struct {
		kind                                                    model.ActionType
		resource, workload, pin, config, placement, measurement string
		blocked, verified                                       bool
	}
	index := map[key]int{}
	var series []QualitySeries
	for _, t := range ordered {
		k := key{t.Kind, t.Resource, t.Workload, t.Topology, t.Config, t.PlacementHash, t.MeasurementHash, t.Blocked, t.PrecommitVerified}
		i, ok := index[k]
		if !ok {
			i = len(series)
			index[k] = i
			series = append(series, QualitySeries{Kind: k.kind, Resource: k.resource, Workload: k.workload, Topology: k.pin, Config: k.config, PlacementHash: k.placement, MeasurementHash: k.measurement, Blocked: k.blocked, Verified: k.verified})
		}
		group := &series[i]
		sample := QualitySample{ID: t.ID, Event: t.EventAt, Models: t.Comparison.Models, Limitations: slices.Clone(t.Comparison.Limitations)}
		if t.Exclusion != nil {
			sample.Limitations = append(sample.Limitations, t.Exclusion.Reasons...)
		}
		if !model.ValidTopologyFingerprint(k.pin) || k.config == "" || k.config == "unknown" {
			sample.Limitations = append(sample.Limitations, "UnknownPlacementRevision")
		}
		if !model.ValidTopologyFingerprint(k.placement) {
			sample.Limitations = append(sample.Limitations, "UnknownPhysicalPlacement")
		}
		if !model.ValidTopologyFingerprint(k.measurement) {
			sample.Limitations = append(sample.Limitations, "UnknownMeasurementContract")
		}
		if len(sample.Models) == 0 || slices.ContainsFunc(sample.Models, func(m ModelError) bool { return m.MAE == nil || m.Compared == 0 || m.Compared != m.Predicted }) {
			sample.Limitations = append(sample.Limitations, "UnscoredReadWindow")
		}
		if len(sample.Limitations) > 0 {
			group.Unscored++
		} else {
			group.Scored++
			lo, hi := *sample.Models[0].MAE, *sample.Models[0].MAE
			for _, m := range sample.Models {
				lo = min(lo, *m.MAE)
				hi = max(hi, *m.MAE)
			}
			if len(sample.Models) > 1 {
				spread := hi - lo
				sample.MAESpread = &spread
			}
			if n := len(group.Events); n > 0 {
				last := group.Events[n-1]
				if len(last.Limitations) == 0 && last.Event.Before(t.EventAt) {
					sample.Change = map[string]float64{}
					for _, m := range sample.Models {
						for _, prev := range last.Models {
							if prev.Model == m.Model {
								sample.Change[m.Model] = *m.MAE - *prev.MAE
							}
						}
					}
				}
			}
		}
		group.Events = append(group.Events, sample)
	}
	return series
}
