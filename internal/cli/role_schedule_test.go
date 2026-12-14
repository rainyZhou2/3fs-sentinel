package cli

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	strict "sigs.k8s.io/json"
)

func roleReport(t *testing.T, dir string, args ...string) maintenance.Schedule {
	t.Helper()
	data := runCLI(t, 10, append([]string{"plan", "schedule", "--input", dir, "--node", "a"}, args...)...)
	var report maintenance.Schedule
	if issues, err := strict.UnmarshalStrict(data, &report); err != nil || len(issues) != 0 {
		t.Fatal(err, issues)
	}
	if report.Complete || !report.RequiresRevalidation || len(report.Batches) > 0 || len(report.Blocked) != 1 || report.Blocked[0].Alternative == nil {
		t.Fatal("role risk did not block maintenance", string(data))
	}
	saved := report.ScheduleHash
	report.ScheduleHash = ""
	hash, err := model.CanonicalHash(report)
	if err != nil || hash != saved {
		t.Fatal("invalid schedule digest", hash, saved, err)
	}
	report.ScheduleHash = saved
	return report
}

func TestRoleScheduleComparison(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()
	s := batchSnapshot(t, at)
	s.Metrics[0].Quality.StaleAfter = at.Add(20 * time.Second)
	for i := range 3 {
		value := float64((i + 1) * 10)
		s.Metrics[i].ReadBPS = &value
	}
	dir := writeLabSnapshot(t, s)
	report := roleReport(t, dir)
	if !report.AssessedAt.Equal(at) || !report.ValidUntil.Equal(at.Add(20*time.Second)) || report.ScreenedRoleChains != 1 || report.Evaluations != 3 {
		t.Fatal("unexpected validity or evaluation count", report)
	}
	a := report.Blocked[0].Alternative
	if a.Status != "RequiresObservedPlacement" || len(a.Chains) != 1 || len(a.Candidates) != 2 || a.Hash != a.Candidates[0].Hash || a.Hash == a.Candidates[1].Hash {
		t.Fatal("expected distinct verified alternatives", a)
	}
	for i, c := range a.Candidates {
		if c.Status != "RequiresObservedPlacement" || c.ChangedPositions != 2+i || len(c.ReadChanges) != 2 {
			t.Fatal("missing simulation or change cost", c)
		}
		for _, r := range c.ReadChanges {
			want := map[string]float64{"proportional": 9, "uniform": 5}[r.Model]
			if r.Before == nil || r.After == nil || r.Delta == nil || *r.Delta != want || *r.After-*r.Before != want {
				t.Fatal("incorrect read change", r)
			}
		}
	}
	stressed := roleReport(t, dir, "--secondary-node", "b")
	for _, c := range stressed.Blocked[0].Alternative.Candidates {
		if c.Status != "SecondaryBlocked" || c.Secondary == nil || c.Secondary.Node != "b" || c.Secondary.Feasible || c.Secondary.Hash == "" {
			t.Fatal("secondary risk hidden", c)
		}
	}
	limited := roleReport(t, dir, "--secondary-node", "e", "--max-evaluations", "2")
	candidates := limited.Blocked[0].Alternative.Candidates
	if limited.Evaluations != 2 || candidates[0].Status != "BudgetExhausted" || candidates[1].Hash != "" || candidates[0].Secondary != nil || limited.Blocked[0].Alternative.IncompleteProjections != 2 {
		t.Fatal("partially evaluated stress marked complete", limited)
	}
}

func TestRoleSchedulePagesAndLimits(t *testing.T) {
	s := healthySnapshot(t, time.Unix(1700000000, 0))
	s.Chains = nil
	s.ChainTables[0].ChainIDs = nil
	for i := range 41 {
		c := model.Chain{ID: fmt.Sprintf("chain-%02d", i), Version: "1", OrderedTargetIDs: []string{"a", "b", "c"}, Quality: s.Quality}
		if i%2 == 1 {
			slices.Reverse(c.OrderedTargetIDs)
		}
		s.Chains = append(s.Chains, c)
		s.ChainTables[0].ChainIDs = append(s.ChainTables[0].ChainIDs, c.ID)
		for _, m := range s.Metrics[:3] {
			m.ChainID = c.ID
			m.ReadBPS, m.WriteBPS = new(float64), new(float64)
			m.BackgroundRead, m.BackgroundWrite, m.SafeReadBPS, m.SafeWriteBPS = nil, nil, nil, nil
			s.Metrics = append(s.Metrics, m)
		}
	}
	for i := range 3 {
		s.Metrics[i].ReadBPS, s.Metrics[i].WriteBPS = new(float64), new(float64)
	}
	second := s.ChainTables[0]
	second.Version = "2"
	s.ChainTables = append(s.ChainTables, second)
	dir := writeLabSnapshot(t, s)
	one := roleReport(t, dir, "--role-limit", "21")
	two := roleReport(t, dir, "--role-limit", "21", "--role-offset", "21")
	first, last := one.Blocked[0].Alternative, two.Blocked[0].Alternative
	if first.Hash == "" || first.Hash != last.Hash || first.TotalChains != 41 || first.TotalGroups != 2 || first.NextOffset != 21 || last.NextOffset != 0 || len(first.Chains) > 0 || len(last.Chains) > 0 || len(first.Groups) != 1 || len(last.Groups) != 1 {
		t.Fatal("page changed projection or missing results", first, last)
	}
	seen := map[string]bool{}
	for i, part := range []*maintenance.Alternative{first, last} {
		g := part.Groups[0]
		if g.Count != 21-i || g.DomainKind != "rack" || g.Domain != "a" || !slices.Equal(g.Tables, []string{"table1@1", "table1@2"}) || g.Role != []string{"Head", "Tail"}[i] {
			t.Fatal("wrong grouping", g)
		}
		for _, row := range g.Conflicts {
			if seen[row.ChainID] || row.Swap[1] != "a" || row.Alternate[1] != "a" {
				t.Fatal(row)
			}
			seen[row.ChainID] = true
		}
	}
	if len(seen) != 41 {
		t.Fatal("incomplete page union", len(seen))
	}
	limited := roleReport(t, dir, "--max-role-chains", "4")
	a := limited.Blocked[0].Alternative
	if limited.Evaluations != 1 || limited.ScreenedRoleChains != 4 || a.UnevaluatedChains != 37 || len(a.Candidates) != 0 || a.Hash != "" || a.Status != "BudgetExhausted" {
		t.Fatal("partial placement simulated", a)
	}
	for _, arg := range []string{"--role-offset=-1", "--role-limit=0", "--role-limit=129", "--max-role-chains=0", "--max-role-chains=8193"} {
		runCLI(t, 2, "plan", "schedule", "--input", dir, "--node", "a", arg)
	}
}

func TestRoleScheduleRespectsTagBoundaries(t *testing.T) {
	s := healthySnapshot(t, time.Unix(1700000000, 0))
	s.Nodes[1].Tags = []string{"other"}
	dir := writeLabSnapshot(t, s)
	report := roleReport(t, dir)
	a := report.Blocked[0].Alternative
	if report.Evaluations != 1 || a.Status != "NoValidInternalSwap" || a.RejectedChains != 1 || a.UnevaluatedChains != 0 || len(a.Candidates) != 0 || a.Groups[0].Conflicts[0].Reason != "NoValidInternalSwap" || !strings.Contains(a.Groups[0].Conflicts[0].Detail, "tag boundary") {
		t.Fatal("role boundary not enforced", a)
	}
	run := func() []byte { return runCLI(t, 10, "plan", "schedule", "--input", dir, "--node", "a") }
	if !bytes.Equal(run(), run()) {
		t.Fatal("non-deterministic schedule")
	}
}

func TestRoleScheduleDoesNotInventLoad(t *testing.T) {
	s := healthySnapshot(t, time.Unix(1700000000, 0))
	s.Metrics[0].ReadBPS = nil
	a := roleReport(t, writeLabSnapshot(t, s)).Blocked[0].Alternative
	if len(a.Candidates) == 0 {
		t.Fatal("missing placement projections")
	}
	for _, c := range a.Candidates {
		if c.Status != "ProjectionBlocked" || len(c.ReadChanges) != 2 {
			t.Fatal(c)
		}
		for _, r := range c.ReadChanges {
			if r.Delta != nil || r.Before != nil || r.After != nil {
				t.Fatal("missing data treated as measured", r)
			}
		}
	}
}
