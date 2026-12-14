package calibration

import (
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Trial struct {
	RejoinedHash string           `json:"rejoinedHash,omitempty"`
	ID           string           `json:"id"`
	Kind         model.ActionType `json:"kind"`
	Resource     string           `json:"resourceId"`
	Workload     string           `json:"workload"`
	PreparedAt   *time.Time       `json:"preparedAt,omitempty"`
	EventAt      time.Time        `json:"eventAt"`
	BaselineHash string           `json:"baselineHash"`
	AnalysisHash string           `json:"analysisHash"`
	ObservedHash string           `json:"observedHash"`
	Comparison   Comparison       `json:"comparison"`
	Recovery     *RecoveryScore   `json:"recovery,omitempty"`
}

type RecoveryScore struct {
	TraceHash string `json:"traceHash,omitempty"`
	Hash      string `json:"snapshotHash"`
	Tasks     int    `json:"tasks"`
	Compared  int    `json:"compared"`
	Within    int    `json:"withinInterval"`
}

type Group struct {
	Kind           model.ActionType `json:"kind"`
	Workload       string           `json:"workload"`
	Trials         int              `json:"trials"`
	Incomplete     int              `json:"incomplete"`
	Models         []ModelError     `json:"models"`
	RecoveryTrials int              `json:"recoveryTrials"`
	Tasks          int              `json:"recoveryTasks"`
	Compared       int              `json:"comparedTasks"`
	Within         int              `json:"withinInterval"`
	HitRate        *float64         `json:"recoveryHitRate"`
	Reasons        []string         `json:"reasons,omitempty"`
}

type Report struct {
	EvidenceVersion string   `json:"evidenceVersion,omitempty"`
	Release         string   `json:"release,omitempty"`
	Cluster         string   `json:"clusterId"`
	PolicyHash      string   `json:"policyHash"`
	Version         string   `json:"simulatorVersion"`
	MaxReadMAE      float64  `json:"maxReadMAEBps"`
	MinHitRate      *float64 `json:"minRecoveryHitRate,omitempty"`
	Trials          []Trial  `json:"trials"`
	Groups          []Group  `json:"groups"`
	Passed          bool     `json:"passed"`
}

// Use the number of comparable target windows as the weight, never a mean
// of drill means. An incomplete trial remains visible and fails the gate.
func (r *Report) Summarize() {
	r.Groups = nil
	r.Passed = len(r.Trials) > 0
	type key struct {
		kind     model.ActionType
		workload string
	}
	indices := map[key]int{}
	for _, trial := range r.Trials {
		k := key{trial.Kind, trial.Workload}
		i, ok := indices[k]
		if !ok {
			i = len(r.Groups)
			indices[k] = i
			r.Groups = append(r.Groups, Group{Kind: k.kind, Workload: k.workload})
		}
		g := &r.Groups[i]
		g.Trials++
		if len(trial.Comparison.Limitations) > 0 {
			g.Incomplete++
		}
		for _, score := range trial.Comparison.Models {
			j := slices.IndexFunc(g.Models, func(v ModelError) bool { return v.Model == score.Model })
			if j < 0 {
				j = len(g.Models)
				g.Models = append(g.Models, ModelError{Model: score.Model})
			}
			v := &g.Models[j]
			v.Predicted += score.Predicted
			if score.MAE != nil && score.Compared > 0 {
				if v.MAE == nil {
					v.MAE = new(float64)
				}
				oldCount := v.Compared
				v.Compared += score.Compared
				if score.Compared > oldCount {
					*v.MAE = *score.MAE + (*v.MAE-*score.MAE)*(float64(oldCount)/float64(v.Compared))
				} else {
					*v.MAE += (*score.MAE - *v.MAE) * (float64(score.Compared) / float64(v.Compared))
				}
			}
		}
		if m := trial.Recovery; m != nil {
			g.RecoveryTrials++
			g.Tasks += m.Tasks
			g.Compared += m.Compared
			g.Within += m.Within
		}
	}
	for i := range r.Groups {
		g := &r.Groups[i]
		if g.Incomplete > 0 || len(g.Models) == 0 {
			g.Reasons = append(g.Reasons, "IncompleteDrill")
		}
		for _, v := range g.Models {
			if v.MAE == nil || v.Compared != v.Predicted {
				g.Reasons = append(g.Reasons, v.Model+": InsufficientCoverage")
			} else if *v.MAE > r.MaxReadMAE {
				g.Reasons = append(g.Reasons, v.Model+": ReadMAEExceeded")
			}
		}
		if g.Compared > 0 {
			rate := float64(g.Within) / float64(g.Compared)
			g.HitRate = &rate
		}
		if g.Compared != g.Tasks || r.MinHitRate != nil && g.RecoveryTrials != g.Trials {
			g.Reasons = append(g.Reasons, "IncompleteRecovery")
		}
		if r.MinHitRate != nil && (g.HitRate == nil || *g.HitRate < *r.MinHitRate) {
			g.Reasons = append(g.Reasons, "RecoveryHitRateNotMet")
		}
		if len(g.Reasons) > 0 {
			r.Passed = false
		}
	}
}
