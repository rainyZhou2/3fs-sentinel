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
	secret := rand.Text()
	cfg := httpserver.Config{Store: store, ExportEnabled: true, TokenHash: sha256.Sum256([]byte(secret)), Namespace: "lab", Leader: func() bool { return true },
		LatestSnapshot: func(ctx context.Context, id string) (httpserver.CaptureStatus, error) {
			return httpserver.CaptureStatus{Hash: m.ContentHash, Complete: true, ConfigVersion: m.ConfigVersion}, ctx.Err()
		},
		PlanPage: func(ctx context.Context, limit int64, cursor string) (any, error) {
			return map[string]any{"namespace": "lab", "items": []map[string]string{{"name": "plan-01", "clusterRef": "east", "phase": "Pending", "actionType": "FailNode", "snapshotHash": m.ContentHash}}}, ctx.Err()
		},
		Rejoin: func(ctx context.Context, name, uid, hash string) (any, error) {
			return maintenance.Verification{PlanUID: uid, AnalysisHash: hash, Before: m.ContentHash, PolicyHash: "sha256:" + strings.Repeat("a", 64), After: "sha256:" + strings.Repeat("b", 64), Nodes: []string{"node-00"}, ValidUntil: time.Now().Add(time.Minute), Checks: []model.FeasibilityCheck{{Dimension: "DataPath", Status: "Blocked", Reasons: []string{"DataPath degraded"}}}}, nil
		},
		PlanSummary: func(ctx context.Context, name string) (any, error) {
			if name == "plan-02" {
				return map[string]any{"phase": "Approved", "approval": map[string]bool{"approvedByHuman": true}, "binding": map[string]string{"planUID": "uid"}, "analysisArtifactHash": "sha256:" + strings.Repeat("c", 64), "batchNodes": []string{"node-00"}}, nil
			}
			return map[string]string{"phase": "Simulated", "analysisArtifactHash": "<svg onload=alert(1)>"}, ctx.Err()
		}}
	server := httptest.NewTLSServer(httpserver.New(cfg).Handler())
	defer server.Close()
	cmd := exec.CommandContext(ctx, "node", "browser.cjs", server.URL)
	cmd.Stdin = strings.NewReader(secret)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(err, strings.ReplaceAll(string(out), secret, "[redacted]"))
	}
}
