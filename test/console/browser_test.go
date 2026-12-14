//go:build browser

package console

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/httpserver"
	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestBrowser(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	store := artifact.Store{Root: t.TempDir()}
	now := time.Now().UTC()
	q := model.DataQuality{Complete: true, ObservedAt: now, StaleAfter: now.Add(time.Minute), MappingVersion: model.StateMappingV1}
	snap := model.ClusterSnapshot{ClusterID: "test-east", ConfigVersion: "43", Capabilities: model.CapabilitySet{ChainVersionCapture: true, ConfigVersion: "43"}, APIVersion: model.SnapshotAPIVersion, CreatedAt: now, ObservedAt: now, Quality: q}
	for i := range 16 {
		id := fmt.Sprintf("node-%02d", i)
		snap.Nodes = append(snap.Nodes, model.ServiceNode{ID: id, Role: "Storage", Rack: id, Status: "HEARTBEAT_CONNECTED", ConfigVersion: "43", Quality: q})
		state := model.Serving
		if i == 14 {
			state = model.Syncing
		}
		if i == 15 {
			state = model.Offline
		}
		snap.Targets = append(snap.Targets, model.Target{ID: fmt.Sprint(i), NodeID: id, State: state, RawPublicState: strings.ToUpper(string(state)), PhysicalDevice: fmt.Sprintf("nvme-%02d", i), Quality: q})
	}
	for i := range 4 {
		table := model.ChainTable{ID: fmt.Sprint(i), Version: "1", Quality: q}
		for j := range 120 {
			id := fmt.Sprintf("chain-%04d", i*120+j)
			table.ChainIDs = append(table.ChainIDs, id)
			snap.Chains = append(snap.Chains, model.Chain{ID: id, Version: "12", OrderedTargetIDs: []string{fmt.Sprint(j % 16), fmt.Sprint((j + 1) % 16), fmt.Sprint((j + 2) % 16)}, Quality: q})
		}
		snap.ChainTables = append(snap.ChainTables, table)
	}
	for _, path := range []string{"ManagementPath", "MetadataPath", "DataPath", "ObservabilityPath"} {
		snap.Paths = append(snap.Paths, model.PathHealth{Path: path, State: "Healthy", ObservedAt: now, Quality: q})
	}
	snap.Recoveries = []model.RecoveryTask{{ID: "rebuild-01", SourceTargetID: "13", DestinationTargetID: "14"}}
	snap.Workloads = []model.WorkloadRecord{{ID: "checkpoint-01", Kind: "checkpoint", ChainTableID: "0", MappingTrusted: true, WindowStart: now.Add(-time.Minute), WindowEnd: now, Quality: q}}
	m, err := store.PutSnapshot(&snap)
	if err != nil {
		t.Fatal(err)
	}
	ready := snap.Clone()
	ready.ClusterID = "ready"
	ready.Nodes = ready.Nodes[:6]
	ready.Targets = ready.Targets[:6]
	ready.Recoveries = nil
	ready.Workloads = nil
	ready.Chains = ready.Chains[:2]
	ready.Chains[1].OrderedTargetIDs = []string{"3", "4", "5"}
	ready.ChainTables = ready.ChainTables[:1]
	ready.ChainTables[0].ChainIDs = ready.ChainTables[0].ChainIDs[:2]
	rate, cap, zero := 10., 100., 0.
	for _, tgt := range ready.Targets {
		ready.Metrics = append(ready.Metrics, model.TargetMetrics{TargetID: tgt.ID, WindowStart: now.Add(-30 * time.Minute), WindowEnd: now, Aggregation: "mean", SchemaVersion: "1", ReadBPS: &rate, WriteBPS: &rate, SafeReadBPS: &cap, SafeWriteBPS: &cap, BackgroundRead: &zero, BackgroundWrite: &zero, Quality: q})
	}
	current, err := store.PutSnapshot(ready)
	if err != nil {
		t.Fatal(err)
	}
	policy := model.DefaultPolicy("storage-east")
	policyHash, err := model.CanonicalHash(policy)
	if err != nil {
		t.Fatal(err)
	}
	analysisHash := "sha256:" + strings.Repeat("c", 64)
	secret := rand.Text()
	cfg := httpserver.Config{Store: store, ExportEnabled: true, TokenHash: sha256.Sum256([]byte(secret)), Namespace: "lab", Leader: func() bool { return true },
		LatestSnapshot: func(ctx context.Context, id string) (httpserver.CaptureStatus, error) {
			if id == "ready" {
				return httpserver.CaptureStatus{Hash: current.ContentHash, Complete: true, ConfigVersion: current.ConfigVersion, Policy: &policy, ObservationPolicyHash: policyHash}, ctx.Err()
			}
			return httpserver.CaptureStatus{Hash: m.ContentHash, Complete: true, ConfigVersion: m.ConfigVersion}, ctx.Err()
		},
		PlanPage: func(ctx context.Context, limit int64, cursor string) (any, error) {
			return map[string]any{"namespace": "lab", "items": []map[string]string{{"name": "replaced", "uid": "retired", "clusterRef": "east", "analysisHash": analysisHash}, {"name": "plan-01", "uid": "active", "analysisHash": "<svg onload=alert(1)>", "clusterRef": "east", "phase": "Pending", "actionType": "FailNode", "snapshotHash": m.ContentHash}}}, ctx.Err()
		},
		Rejoin: func(ctx context.Context, name, uid, hash string) (any, error) {
			checks := []model.FeasibilityCheck{{Dimension: "DataPath", Status: "Blocked", Reasons: []string{"DataPath degraded"}}}
			for _, dimension := range []string{"Snapshot", "Topology", "ManagementPath", "MetadataPath", "ObservabilityPath", "Traffic", "AffectedChains", "Recovery"} {
				checks = append(checks, model.FeasibilityCheck{Dimension: dimension, Status: "Pass"})
			}
			return maintenance.Verification{BeforeObservedAt: now.Add(-time.Minute), AfterObservedAt: now, PlanUID: uid, AnalysisHash: hash, Before: m.ContentHash, PolicyHash: "sha256:" + strings.Repeat("a", 64), After: "sha256:" + strings.Repeat("b", 64), Nodes: []string{"node-00"}, ValidUntil: time.Now().Add(time.Minute), Checks: checks}, nil
		},
		Assessment: func(ctx context.Context, name, uid, hash string) (any, error) {
			if name != "plan-03" || uid != "active" || hash != analysisHash {
				return nil, fmt.Errorf("changed")
			}
			return map[string]any{"planUID": uid, "analysisHash": hash, "snapshotHash": current.ContentHash, "policyHash": policyHash, "checks": []model.FeasibilityCheck{{Dimension: "Traffic", Status: "Blocked", Reasons: []string{"UnverifiedCapacity"}}}}, nil
		},
		PlanSummary: func(ctx context.Context, name string) (any, error) {
			if name == "plan-03" || name == "plan-04" {
				phase, hash, nodes := "Simulated", current.ContentHash, []string{"node-00"}
				if name == "plan-04" {
					phase, hash, nodes = "Superseded", "sha256:"+strings.Repeat("e", 64), []string{"node-01", "node-04"}
				}
				return map[string]any{"name": name, "uid": "active", "namespace": "lab", "clusterId": "ready", "clusterRef": "storage-east", "phase": phase, "actionType": "EvaluateMaintenanceBatch", "snapshot": map[string]any{"hash": hash, "observedAt": now}, "binding": map[string]string{"planUID": "active", "policyHash": policyHash}, "analysisArtifactHash": analysisHash, "batchNodes": nodes}, nil
			}
			if name == "plan-02" {
				return map[string]any{"phase": "Approved", "approval": map[string]bool{"approvedByHuman": true}, "binding": map[string]string{"planUID": "uid"}, "analysisArtifactHash": "sha256:" + strings.Repeat("c", 64), "batchNodes": []string{"node-00"}}, nil
			}
			return map[string]string{"uid": "active", "namespace": "lab", "name": name, "phase": "Simulated", "analysisArtifactHash": "<svg onload=alert(1)>"}, ctx.Err()
		}}
	server := httptest.NewTLSServer(httpserver.New(cfg).Handler())
	defer server.Close()
	cmd := exec.CommandContext(ctx, "node", "browser.cjs", server.URL)
	cmd.Stdin = strings.NewReader(secret)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(err, strings.ReplaceAll(string(out), secret, "[redacted]"))
	}
}
