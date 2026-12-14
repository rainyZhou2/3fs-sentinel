package calibration

import (
	"math"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Trial struct {
	Topology          string           `json:"topologyFingerprint,omitempty"`
	Config            string           `json:"configVersion,omitempty"`
	BlockedReasons    []string         `json:"blockedReasons,omitempty"`
	ReceiptStatus     string           `json:"receiptStatus"`
	Blocked           bool             `json:"blockedByModel"`
	PrecommitVerified bool             `json:"precommitVerified"`
	ReceiptKeyHash    string           `json:"receiptKeyHash,omitempty"`
	ReceiptIssuedAt   *time.Time       `json:"receiptIssuedAt,omitempty"`
	RejoinedHash      string           `json:"rejoinedHash,omitempty"`
	ID                string           `json:"id"`
	Kind              model.ActionType `json:"kind"`
	Resource          string           `json:"resourceId"`
	Workload          string           `json:"workload"`
	PreparedAt        *time.Time       `json:"preparedAt,omitempty"`
	EventAt           time.Time        `json:"eventAt"`
	BaselineHash      string           `json:"baselineHash"`
	AnalysisHash      string           `json:"analysisHash"`
	ObservedHash      string           `json:"observedHash"`
	Comparison        Comparison       `json:"comparison"`
	Recovery          *RecoveryScore   `json:"recovery,omitempty"`
}

type PointError struct {
	TaskID   string  `json:"taskId"`
	Signed   float64 `json:"signedErrorSeconds"`
	Absolute float64 `json:"absoluteErrorSeconds"`
	Relative float64 `json:"absoluteRelativeError"`
}

type PointSummary struct {
	Samples                   int      `json:"samples"`
	MAE                       float64  `json:"meanAbsoluteErrorSeconds"`
	MeanAbsoluteRelativeError float64  `json:"meanAbsoluteRelativeError"`
	Bias                      float64  `json:"biasSeconds"`
	P50                       float64  `json:"p50AbsoluteErrorSeconds"`
	P95                       float64  `json:"p95AbsoluteErrorSeconds"`
	ToleranceRate             *float64 `json:"withinToleranceRate"`
}

type RecoveryScore struct {
	Intervals int               `json:"intervalSamples"`
	HitRate   *float64          `json:"recoveryHitRate"`
	Points    *PointSummary     `json:"pointSummary,omitempty"`
	Errors    []PointError      `json:"pointErrors,omitempty"`
	Unscored  map[string]string `json:"unscoredTasks,omitempty"`
	TraceHash string            `json:"traceHash,omitempty"`
	Hash      string            `json:"snapshotHash"`
	Tasks     int               `json:"tasks"`
	Compared  int               `json:"compared"`
	Within    int               `json:"withinInterval"`
}

func ScoreRecovery(estimates []model.RecoveryResult, elapsed map[string]float64, toleranceNanos *int64) RecoveryScore {
	score := RecoveryScore{Tasks: len(estimates), Unscored: map[string]string{}}
	for _, result := range estimates {
		observed, ok := elapsed[result.TaskID]
		e := result.RecoverySeconds
		switch {
		case !ok || !(observed > 0 && observed <= math.MaxFloat64):
			score.Unscored[result.TaskID] = "MissingCompletion"
			continue
		case !e.Known || e.Unit != "s" || e.Method == "" || e.Confidence == "" || e.Confidence == "Unknown" || !(e.Lower >= 0 && e.Lower <= e.Upper && e.Upper <= math.MaxFloat64):
			score.Unscored[result.TaskID] = "UnconfirmedEstimate"
			continue
		case e.Lower == e.Upper:
			signed := e.Lower - observed
			relative := math.Abs(signed) / observed
			if math.IsInf(relative, 0) {
				score.Unscored[result.TaskID] = "RelativeErrorOverflow"
				continue
			}
			score.Errors = append(score.Errors, PointError{TaskID: result.TaskID, Signed: signed, Absolute: math.Abs(signed), Relative: relative})
		default:
			score.Intervals++
			if observed >= e.Lower && observed <= e.Upper {
				score.Within++
			}
		}
		score.Compared++
	}
	score.Points = summarizePoints(score.Errors, toleranceNanos)
	score.HitRate = fraction(score.Within, score.Intervals)
	return score
}

func fraction(hits, count int) *float64 {
	if count == 0 {
		return nil
	}
	value := float64(hits) / float64(count)
	return &value
}

func summarizePoints(points []PointError, toleranceNanos *int64) *PointSummary {
	if len(points) == 0 {
		return nil
	}
	s := &PointSummary{Samples: len(points)}
	absolute := make([]float64, len(points))
	hits := 0
	for i, point := range points {
		s.MAE += (point.Absolute - s.MAE) / float64(i+1)
		s.MeanAbsoluteRelativeError += (point.Relative - s.MeanAbsoluteRelativeError) / float64(i+1)
		s.Bias += (point.Signed - s.Bias) / float64(i+1)
		absolute[i] = point.Absolute
		// The completion trace has nanosecond resolution. Round once before comparing.
		if toleranceNanos != nil && math.Round(point.Absolute*1e9) <= float64(*toleranceNanos) {
			hits++
		}
	}
	slices.Sort(absolute)
	s.P50 = absolute[(len(absolute)*50-1)/100]
	s.P95 = absolute[(len(absolute)*95-1)/100]
	if toleranceNanos != nil {
		s.ToleranceRate = fraction(hits, len(points))
	}
	return s
}

type Group struct {
	Blocked        bool             `json:"blockedByModel"`
	Scored         int              `json:"scored"`
	Intervals      int              `json:"intervalSamples"`
	Points         *PointSummary    `json:"pointSummary,omitempty"`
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
	Quality             []QualitySeries `json:"qualitySeries,omitempty"`
	BacktestOnly        bool            `json:"backtestOnly"`
	PointToleranceNanos *int64          `json:"pointToleranceNanos,omitempty"`
	PrecommitVerified   bool            `json:"precommitVerified"`
	AcceptancePassed    bool            `json:"acceptancePassed"`
	EvidenceVersion     string          `json:"evidenceVersion,omitempty"`
	Release             string          `json:"release,omitempty"`
	Cluster             string          `json:"clusterId"`
	PolicyHash          string          `json:"policyHash"`
	Version             string          `json:"simulatorVersion"`
	MaxReadMAE          float64         `json:"maxReadMAEBps"`
	MinHitRate          *float64        `json:"minRecoveryHitRate,omitempty"`
	Trials              []Trial         `json:"trials"`
	Groups              []Group         `json:"groups"`
	Passed              bool            `json:"passed"`
}

// Use the number of comparable target windows as the weight, never a mean
// of drill means. An incomplete trial remains visible and fails the gate.
func (r *Report) Summarize() {
	r.Groups = nil
	r.Quality = qualitySeries(r.Trials)
	r.Passed = len(r.Trials) > 0 && !r.BacktestOnly
	r.PrecommitVerified = len(r.Trials) > 0 && r.EvidenceVersion == "v3"
	type key struct {
		kind     model.ActionType
		workload string
		blocked  bool
	}
	indices := map[key]int{}
	var points [][]PointError
	for _, trial := range r.Trials {
		k := key{trial.Kind, trial.Workload, trial.Blocked}
		r.PrecommitVerified = r.PrecommitVerified && trial.PrecommitVerified
		i, ok := indices[k]
		if !ok {
			i = len(r.Groups)
			indices[k] = i
			r.Groups = append(r.Groups, Group{Kind: k.kind, Workload: k.workload, Blocked: k.blocked})
			points = append(points, nil)
		}
		g := &r.Groups[i]
		g.Trials++
		if len(trial.Comparison.Limitations) > 0 || len(trial.Comparison.Models) == 0 {
			g.Incomplete++
		} else {
			g.Scored++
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
			g.Intervals += m.Intervals
			points[i] = append(points[i], m.Errors...)
		}
	}
	for i := range r.Groups {
		g := &r.Groups[i]
		if g.Blocked {
			g.Reasons = append(g.Reasons, "BlockedForecast")
		}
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
		g.Points = summarizePoints(points[i], r.PointToleranceNanos)
		g.HitRate = fraction(g.Within, g.Intervals)
		if g.Compared != g.Tasks || g.Compared != g.Intervals+len(points[i]) || r.MinHitRate != nil && g.RecoveryTrials != g.Trials {
			g.Reasons = append(g.Reasons, "IncompleteRecovery")
		}
		if r.MinHitRate != nil && (g.Compared == 0 || g.HitRate != nil && *g.HitRate < *r.MinHitRate) {
			g.Reasons = append(g.Reasons, "RecoveryHitRateNotMet")
		}
		if r.MinHitRate != nil && g.Points != nil && (g.Points.ToleranceRate == nil || *g.Points.ToleranceRate < *r.MinHitRate) {
			g.Reasons = append(g.Reasons, "PointToleranceRateNotMet")
		}
		if len(g.Reasons) > 0 {
			r.Passed = false
		}
	}
	if r.EvidenceVersion == "v3" && (!r.PrecommitVerified || r.PointToleranceNanos == nil || r.MinHitRate == nil) {
		r.Passed = false
	}
	r.AcceptancePassed = r.Passed && r.PrecommitVerified
}
