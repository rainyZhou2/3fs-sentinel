package workload_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/workload"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func hotTable(jobs, chains int) *model.ClusterSnapshot {
	at := time.Unix(1700000000, 0).UTC()
	q := model.DataQuality{Complete: true, ObservedAt: at}
	s := &model.ClusterSnapshot{ChainTables: []model.ChainTable{{ID: "table", Quality: q}}, Metrics: []model.TargetMetrics{{TargetID: "t", WindowStart: at.Add(-time.Minute), WindowEnd: at, Quality: q}}}
	for i := range chains {
		id := strconv.Itoa(i)
		s.Chains = append(s.Chains, model.Chain{ID: id, OrderedTargetIDs: []string{"t"}, Quality: q})
		s.ChainTables[0].ChainIDs = append(s.ChainTables[0].ChainIDs, id)
	}
	for i := range jobs {
		s.Workloads = append(s.Workloads, model.WorkloadRecord{ID: strconv.Itoa(i), Kind: "Checkpoint", WindowStart: at.Add(-time.Minute), WindowEnd: at, MappingTrusted: true, ChainTableID: "table", Quality: q, SLOBreached: model.SLOBreached})
	}
	return s
}

func TestWorkloadBudget(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		jobs, chains, findings int
	}{
		{"records", 50_001, 1, 0},
		{"positions", 2001, 1000, 0},
		{"findings", 1, 1000, 2001},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := hotTable(tc.jobs, tc.chains)
			findings := make([]model.Finding, tc.findings)
			for i := range findings {
				findings[i] = model.Finding{ID: strconv.Itoa(i), ResourceKind: "Target", ResourceID: "t"}
			}
			got, err := (workload.Analyzer{}).Analyze(t.Context(), s, findings)
			if err == nil || !strings.Contains(err.Error(), "WorkloadBudgetExceeded") || !strings.Contains(err.Error(), tc.name) || got != nil {
				t.Fatal("budget overrun returned partial or successful correlation", len(got), err)
			}
		})
	}
}

func TestWorkloadBudgetAllowsExactLimitAndSkipsUnknown(t *testing.T) {
	s := hotTable(2003, 1000)
	s.Workloads[0].SLOBreached = model.SLOMissing
	s.Workloads[1].SLOBreached = model.SLONull
	s.Workloads[2].SLOBreached = model.SLONotBreached
	got, err := (workload.Analyzer{}).Analyze(t.Context(), s, nil)
	if err != nil || len(got) != 2000 {
		t.Fatal(len(got), err)
	}
}

// Cancel during an inner loop without depending on scheduler timing.
type cancelDuring struct {
	context.Context
	checks int
	cancel context.CancelFunc
}

func (c *cancelDuring) Err() error {
	c.checks--
	if c.checks == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

func TestWorkloadCancellation(t *testing.T) {
	for _, stage := range []string{"index", "target", "links"} {
		t.Run(stage, func(t *testing.T) {
			s := hotTable(1, 1)
			var findings []model.Finding
			switch stage {
			case "index":
				s.Metrics = make([]model.TargetMetrics, 4096)
			case "target":
				s.Chains[0].OrderedTargetIDs = make([]string, 4096)
			case "links":
				findings = make([]model.Finding, 4096)
				for i := range findings {
					findings[i] = model.Finding{ID: strconv.Itoa(i), ResourceKind: "Target", ResourceID: "t"}
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := &cancelDuring{Context: ctx, checks: len(findings) + 32, cancel: cancel}
			got, err := (workload.Analyzer{}).Analyze(c, s, findings)
			if !errors.Is(err, context.Canceled) || got != nil {
				t.Fatalf("cancellation lost: got %d records, %v", len(got), err)
			}
		})
	}
}

func TestWorkloadRepeatedOutputBudget(t *testing.T) {
	s := hotTable(1025, 1)
	findings := []model.Finding{{ID: strings.Repeat("x", 16<<10), ChainID: "0"}}
	got, err := (workload.Analyzer{}).Analyze(t.Context(), s, findings)
	if !errors.Is(err, workload.ErrBudgetExceeded) || got != nil || !strings.Contains(err.Error(), "bytes") {
		t.Fatal(len(got), err)
	}
}
