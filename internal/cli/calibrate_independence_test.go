package cli

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/calibration"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestAuditDuplicateScoring(t *testing.T) {
	at := time.Now().UTC().Add(-6 * time.Hour).Truncate(time.Second)
	public, private := receiptKeys(t)
	var m drillManifest
	run := func(code int, args ...string) calibration.Report {
		t.Helper()
		out := runCLI(t, code, append([]string{"lab", "calibrate", "--manifest", writePlan(t, labJSON(t, m)), "--receipt-key", public}, args...)...)
		var r calibration.Report
		if err := json.Unmarshal(out, &r); err != nil || r.AcceptancePassed != (code == 0) || r.Passed != (code == 0) || !r.PrecommitVerified || r.ScoringVersion != "calibration-v2" || r.Independence == nil || r.Independence.RawTrials != len(m.Cases) || len(r.Trials) != len(m.Cases) || len(r.Groups) != 1 || r.Groups[0].Points == nil {
			t.Fatal(err, string(out))
		}
		return r
	}
	for i, start := range []time.Time{at, at.Add(2 * time.Hour), at.Add(2*time.Hour + time.Second), at.Add(4 * time.Hour)} {
		f, rec := receiptFixture(t, start, false, time.Minute)
		*f.MinHitRate = 0.6
		if i == 0 {
			m = f
			m.Cases = nil
		}
		d := f.Cases[0]
		d.ID = fmt.Sprintf("case%d", i)
		rec.Criteria = f.criteria(d)
		raw := labJSON(t, rec)
		signed, err := signReceipt(private, fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(raw))), rec, rec.PreparedAt.Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		d.Prediction = writePlan(t, raw)
		d.Receipt = writePlan(t, labJSON(t, signed))
		if i == 2 {
			prior := m.Cases[1]
			repack := func(dir string) (string, string) {
				s, _, err := artifact.ReadSnapshot(dir, artifact.DefaultLimits())
				if err != nil {
					t.Fatal(err)
				}
				s.CreatedAt = s.CreatedAt.Add(time.Second)
				return pinnedCapture(t, s)
			}
			d.Observed, d.ObservedHash = repack(prior.Observed)
			d.Recovery, d.RecoveryHash = repack(prior.Recovery)
			d.Rejoined, d.RejoinedHash = repack(prior.Rejoined)
			start = start.Add(-time.Second)
		}
		elapsed := 2 * time.Second
		if i == 0 {
			elapsed = 5 * time.Second
		}
		sample := start.Add(35 * time.Minute)
		data := labJSON(t, map[string]any{"version": "v1", "snapshotHash": d.RecoveryHash, "completed": []any{map[string]any{"taskId": "r1", "sampledAt": sample, "completedAt": sample.Add(elapsed)}}})
		d.Trace, d.TraceHash = writePlan(t, data), fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(data)))
		m.Cases = append(m.Cases, d)
		if i != 1 && i != 2 {
			continue
		}
		r := run(10)
		if r.Groups[0].Points.Samples != 2 || *r.Groups[0].Points.ToleranceRate != 0.5 || r.Groups[0].Models[0].Compared != 4 || r.Independence.IndependentTrials != 2 || r.Independence.IndependentTasks != 2 || r.Independence.ExcludedTrials != i-1 || r.Independence.ExcludedTasks != i-1 {
			t.Fatal(r)
		}
		if i == 2 {
			e := r.Trials[2].Exclusion
			if e == nil || e.ConflictsWith != "case1" || !slices.Equal(e.Reasons, []string{"ReusedRecoveryObservation", "OverlappingCounterWindows", "OverlappingFaultEvents"}) || len(r.RawGroups) != 1 || r.RawGroups[0].Points.Samples != 3 || *r.RawGroups[0].Points.ToleranceRate != 2./3 || r.Quality[0].Scored != 2 || r.Quality[0].Unscored != 1 {
				t.Fatal(r)
			}
		}
	}
	// All independent events meet the threshold. An extra overlapping observation
	// must still block the batch, even if it was listed before the original.
	slices.Reverse(m.Cases)
	r := run(10)
	if r.Independence.IndependentTrials != 3 || r.Independence.ExcludedTrials != 1 || r.Trials[1].Exclusion == nil || r.Trials[1].Exclusion.ConflictsWith != "case1" || *r.Groups[0].Points.ToleranceRate != 2./3 || len(r.Groups[0].Reasons) != 0 {
		t.Fatal(r)
	}
	duplicate, original := &m.Cases[1], m.Cases[2]
	duplicate.Observed, duplicate.ObservedHash = original.Observed, original.ObservedHash
	if r = run(10, "--backtest"); !r.BacktestOnly || r.Independence.ExcludedTrials != 1 || !slices.Contains(r.Trials[1].Exclusion.Reasons, "ReusedSnapshot") || *r.Groups[0].Points.ToleranceRate != 2./3 {
		t.Fatal(r)
	}
	m.Cases = slices.Delete(m.Cases, 1, 2)
	r = run(0)
	if r.Independence.IndependentTrials != 3 || r.Independence.ExcludedTrials != 0 || r.Groups[0].Points.Samples != 3 || *r.Groups[0].Points.ToleranceRate != 2./3 || len(r.RawGroups) != 0 {
		t.Fatal(r)
	}
}
