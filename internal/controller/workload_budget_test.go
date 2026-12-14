package controller

import (
	"strconv"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func workloadOverload(table *model.ChainTable, chain model.Chain) ([]model.Chain, []model.WorkloadRecord) {
	var chains []model.Chain
	for i := range 1000 {
		c := chain
		c.ID = "extra-" + strconv.Itoa(i)
		chains = append(chains, c)
		table.ChainIDs = append(table.ChainIDs, c.ID)
	}
	var jobs []model.WorkloadRecord
	at := chain.Quality.ObservedAt
	for i := range 2000 {
		jobs = append(jobs, model.WorkloadRecord{ID: strconv.Itoa(i), Kind: "Checkpoint", SLOBreached: model.SLOBreached, MappingTrusted: true, ChainTableID: table.ID, Quality: chain.Quality, WindowStart: at.Add(-time.Minute), WindowEnd: at})
	}
	return chains, jobs
}

func TestWorkloadBudgetPlan(t *testing.T) {
	f := newPlanFixture(t)
	var p v1alpha1.StorageMaintenancePlan
	f.read(f.request.Name, &p)
	var c v1alpha1.StorageCluster
	f.read(p.Spec.ClusterRef, &c)
	s, _, err := f.store.GetSnapshot(p.Spec.Snapshot.Hash, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	chains, jobs := workloadOverload(&s.ChainTables[0], s.Chains[0])
	s.Chains = append(s.Chains, chains...)
	s.Workloads = jobs
	m, err := f.store.PutSnapshot(s)
	if err != nil {
		t.Fatal(err)
	}
	c.Status.LatestSnapshotHash = m.ContentHash
	c.Status.ChainVersionsHash, err = planner.ChainVersionsHash(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.c.Status().Update(t.Context(), &c); err != nil {
		t.Fatal(err)
	}
	p.Spec.Snapshot.Hash = m.ContentHash
	if err := f.c.Update(t.Context(), &p); err != nil {
		t.Fatal(err)
	}
	f.step("Pending")
	f.step("Simulating")
	status := f.step("Failed").Status
	if status.FeasibleByModel || status.AnalysisArtifactHash != "" || len(status.Conditions) != 1 || status.Conditions[0].Reason != "WorkloadBudgetExceeded" {
		t.Fatal(status)
	}
}
