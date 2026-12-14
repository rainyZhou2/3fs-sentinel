package simulator

import "github.com/3fsrf/3fs-reliability-fabric/internal/model"

// Pressure scenarios add failures to an unchanged primary set. A chain shared
// with the primary is already counted, even if it loses another replica.
func ImpactChange(primary, stress model.AnalysisResult) model.ImpactChange {
	delta := model.ImpactChange{AdditionalTargets: len(stress.Blast.FailedTargetIDs) - len(primary.Blast.FailedTargetIDs), AdditionalChains: len(stress.Blast.AffectedChainIDs) - len(primary.Blast.AffectedChainIDs)}
	if stress.Redirection != nil {
		for _, scenario := range stress.Redirection.Models {
			delta.Peaks = append(delta.Peaks, Peak(scenario))
		}
	}
	return delta
}

func Peak(s model.RedirectionModelResult) model.ProjectionPeak {
	peak := model.ProjectionPeak{Model: s.Model}
	if len(s.Loads) == 0 {
		return peak
	}
	read, write, util := 0., 0., 0.
	peak.Read, peak.Write, peak.Utilization = &read, &write, &util
	for _, load := range s.Loads {
		if load.ProjectedReadBPS.Known {
			read = max(read, load.ProjectedReadBPS.Upper)
		} else {
			peak.Read = nil
		}
		if load.ProjectedWriteBPS.Known {
			write = max(write, load.ProjectedWriteBPS.Upper)
		} else {
			peak.Write = nil
		}
		if load.Utilization.Known {
			util = max(util, load.Utilization.Upper)
		} else {
			peak.Utilization = nil
		}
	}
	return peak
}
