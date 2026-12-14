package controller

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	jsonpatch "github.com/evanphx/json-patch/v5"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

type planFixture struct {
	t       *testing.T
	c       client.Client
	now     time.Time
	store   artifact.Store
	request ctrl.Request
	key     []byte
}

func newPlanFixture(t *testing.T) *planFixture {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	q := model.DataQuality{Source: "admin", Complete: true, ObservedAt: now, StaleAfter: now.Add(time.Minute), Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}
	s := &model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "stage", CreatedAt: now, ObservedAt: now, ConfigVersion: "10", Capabilities: model.CapabilitySet{ChainVersionCapture: true, ConfigVersion: "10"}, Quality: q}
	for _, name := range []string{"ManagementPath", "DataPath", "MetadataPath", "ObservabilityPath"} {
		s.Paths = append(s.Paths, model.PathHealth{Path: name, State: "Healthy", ObservedAt: now, Quality: q})
	}
	for _, id := range []string{"1", "2", "3"} {
		baseline, limit, background := 10.0, 100.0, 0.0
		s.Metrics = append(s.Metrics, model.TargetMetrics{TargetID: id, WindowStart: now.Add(-time.Minute), WindowEnd: now, Aggregation: "mean", SchemaVersion: "1", ReadBPS: &baseline, WriteBPS: &baseline, SafeReadBPS: &limit, SafeWriteBPS: &limit, BackgroundRead: &background, BackgroundWrite: &background, Quality: q})
		s.Nodes = append(s.Nodes, model.ServiceNode{ID: id, Role: "Storage", Status: "HEARTBEAT_CONNECTED", Rack: id, ConfigVersion: "10", Quality: q})
		s.Targets = append(s.Targets, model.Target{ID: id, NodeID: id, PhysicalDevice: "disk" + id, State: model.Serving, RawLocalState: "SERVING", RawPublicState: "SERVING", Quality: q})
	}
	s.Chains = []model.Chain{{ID: "1", Version: "4", OrderedTargetIDs: []string{"1", "2", "3"}, Quality: q}}
	s.ChainTables = []model.ChainTable{{ID: "1", Version: "5", ChainIDs: []string{"1"}, Quality: q}}
	store := artifact.Store{Root: t.TempDir()}
	manifest, err := store.PutSnapshot(s)
	if err != nil {
		t.Fatal(err)
	}
	hash, err := planner.ChainVersionsHash(s)
	if err != nil {
		t.Fatal(err)
	}
	metadata := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: "test", UID: types.UID(name + "-uid"), Generation: 1}
	}
	cluster := &v1alpha1.StorageCluster{ObjectMeta: metadata("cluster"), Spec: v1alpha1.StorageClusterSpec{ClusterID: s.ClusterID, Observation: v1alpha1.ObservationSpec{MaxSnapshotAge: metav1.Duration{Duration: time.Minute}}}, Status: v1alpha1.StorageClusterStatus{LatestSnapshotHash: manifest.ContentHash, ObservedConfigVersion: s.ConfigVersion, ChainVersionsHash: hash, SnapshotComplete: true, Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, ObservedGeneration: 1}}}}
	p := &v1alpha1.StorageReliabilityPolicy{ObjectMeta: metadata("policy"), Spec: v1alpha1.StorageReliabilityPolicySpec{ClusterRef: cluster.Name, Mode: "recommend", FailureDomains: v1alpha1.FailureDomainPolicy{RequiredChainSpread: "node", PreferredChainSpread: "rack"}, Guardrails: v1alpha1.GuardrailPolicy{MinServingTargetsPerChain: 2, MaxAffectedChainRatio: 1, MaxProjectedTargetUtilization: 0.8, MaxConcurrentRecoveries: 2, SnapshotMaxAge: metav1.Duration{Duration: time.Minute}, RequireApproval: true, AllowedActions: []string{"Recommend"}}, Traffic: v1alpha1.TrafficPolicy{BaselineWindow: metav1.Duration{Duration: time.Minute}, RedistributionModels: []string{"uniform"}}, Recovery: v1alpha1.RecoveryPolicy{ReserveProductionBandwidthPercent: 50}}}
	config := &corev1.ConfigMap{ObjectMeta: metadata("action"), Data: map[string]string{"action.json": `{"type":"FailNode","resourceId":"2"}`}}
	plan := &v1alpha1.StorageMaintenancePlan{ObjectMeta: metadata("maintenance"), Spec: v1alpha1.MaintenancePlanSpec{ClusterRef: cluster.Name, PolicyRef: p.Name, Snapshot: v1alpha1.SnapshotReference{Hash: manifest.ContentHash, ConfigVersion: s.ConfigVersion, ObservedAt: metav1.NewTime(now)}, Action: v1alpha1.PlanAction{Type: "FailNode", ActionConfigMapRef: &corev1.LocalObjectReference{Name: config.Name}}, Approval: v1alpha1.ApprovalSpec{Required: true}}}
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(plan, p, cluster).WithObjects(plan, p, cluster, config).Build()
	if _, err := (&PolicyReconciler{Client: c}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(p)}); err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	return &planFixture{t, c, now, store, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(plan)}, key}
}

func (f *planFixture) read(name string, obj client.Object) {
	f.t.Helper()
	if err := f.c.Get(f.t.Context(), client.ObjectKey{Namespace: "test", Name: name}, obj); err != nil {
		f.t.Fatal(err)
	}
}
func (f *planFixture) reconciler() *MaintenancePlanReconciler {
	return &MaintenancePlanReconciler{Client: f.c, Reader: f.c, ApprovalKey: f.key, Store: f.store, Now: func() time.Time { return f.now }}
}
func (f *planFixture) step(want string) *v1alpha1.StorageMaintenancePlan {
	f.t.Helper()
	if _, err := f.reconciler().Reconcile(f.t.Context(), f.request); err != nil {
		f.t.Fatal(err)
	}
	var plan v1alpha1.StorageMaintenancePlan
	f.read(f.request.Name, &plan)
	if plan.Status.Phase != want {
		f.t.Fatalf("want %s, got %+v", want, plan.Status)
	}
	return &plan
}

func (f *planFixture) simulate() *v1alpha1.StorageMaintenancePlan {
	f.t.Helper()
	f.step("Pending")
	f.step("Simulating")
	return f.step("Simulated")
}

func approvalRequest(t *testing.T, p *v1alpha1.StorageMaintenancePlan) admission.Request {
	t.Helper()
	var req admission.Request
	req.Operation = admissionv1.Update
	req.Name, req.Namespace = p.Name, p.Namespace
	req.UserInfo.Username = "operator"
	req.UserInfo.Groups = []string{"3fsrf:approvers"}
	var err error
	req.OldObject.Raw, err = json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	next := p.DeepCopy()
	next.Spec.Approval.Approved = true
	next.Spec.Approval.ReviewedAnalysisHash = p.Status.AnalysisArtifactHash
	req.Object.Raw, err = json.Marshal(next)
	if err != nil {
		t.Fatal(err)
	}
	return req
}
func (f *planFixture) signed(p *v1alpha1.StorageMaintenancePlan) *v1alpha1.StorageMaintenancePlan {
	t := f.t
	t.Helper()
	req := approvalRequest(t, p)
	resp := f.reconciler().MaintenancePlanAdmission()(t.Context(), req)
	if !resp.Allowed || len(resp.Patches) == 0 {
		t.Fatalf("approval denied: %+v", resp.Result)
	}
	encoded, err := json.Marshal(resp.Patches)
	if err != nil {
		t.Fatal(err)
	}
	patch, err := jsonpatch.DecodePatch(encoded)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := patch.Apply(req.Object.Raw)
	if err != nil {
		t.Fatal(err)
	}
	var out v1alpha1.StorageMaintenancePlan
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	out.Generation++
	return &out
}

func TestPlanRestartAndApproval(t *testing.T) {
	f := newPlanFixture(t)
	p := f.simulate()
	if !p.Status.FeasibleByModel || p.Status.AnalysisArtifactHash == "" {
		t.Fatalf("unexpected simulation: %+v", p.Status)
	}
	if q := f.step("Simulated"); q.ResourceVersion != p.ResourceVersion {
		t.Fatal("idle reconcile rewrote status")
	}
	signed := f.signed(p)
	if err := f.c.Update(t.Context(), signed); err != nil {
		t.Fatal(err)
	}
	approved := f.step("Approved")
	a := approved.Status.Approval
	if a.Approver != "operator" || !a.ApprovedByHuman || a.AnalysisHash != p.Status.AnalysisArtifactHash || a.SnapshotHash != p.Spec.Snapshot.Hash || approved.Status.AcceptedByMgmtd || approved.Status.ObservedInCluster || approved.Status.PerformanceValidated {
		t.Fatalf("invalid approval: %+v", approved.Status)
	}
	f.now = f.now.Add(time.Minute)
	if !f.step("Superseded").Status.Approval.ApprovedByHuman {
		t.Fatal("lost historical approval")
	}
}

func TestStaleApprovalBlocked(t *testing.T) {
	for _, tc := range []string{"identity", "spec", "generation", "policy", "configuration", "cluster", "chain version", "expired", "hash", "missing analysis", "untrusted", "future", "review missing", "review changed"} {
		t.Run(tc, func(t *testing.T) {
			f := newPlanFixture(t)
			p := f.signed(f.simulate())
			switch tc {
			case "review missing":
				p.Spec.Approval.ReviewedAnalysisHash = ""
			case "review changed":
				p.Spec.Approval.ReviewedAnalysisHash = p.Spec.Snapshot.Hash
			case "identity":
				p.Spec.Approval.Approver = "another"
			case "spec":
				p.Spec.Approval.Required = false
			case "generation":
				p.Generation++
			case "policy":
				var pol v1alpha1.StorageReliabilityPolicy
				f.read("policy", &pol)
				pol.Spec.Guardrails.SnapshotMaxAge.Duration += time.Second
				if err := f.c.Update(t.Context(), &pol); err != nil {
					t.Fatal(err)
				}
			case "configuration":
				var c corev1.ConfigMap
				f.read("action", &c)
				c.Data["action.json"] += " "
				if err := f.c.Update(t.Context(), &c); err != nil {
					t.Fatal(err)
				}
			case "cluster", "chain version", "hash":
				var c v1alpha1.StorageCluster
				f.read("cluster", &c)
				if tc == "cluster" {
					c.Status.SnapshotComplete = false
				} else if tc == "chain version" {
					c.Status.ChainVersionsHash = "changed"
				} else {
					c.Status.LatestSnapshotHash = "changed"
				}
				if err := f.c.Status().Update(t.Context(), &c); err != nil {
					t.Fatal(err)
				}
			case "expired":
				f.now = f.now.Add(time.Minute)
			case "missing analysis":
				if err := f.store.Delete(p.Status.AnalysisArtifactHash); err != nil {
					t.Fatal(err)
				}
			case "untrusted":
				f.key = nil
			case "future":
				f.now = f.now.Add(-time.Second)
			}
			if err := f.c.Update(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			if f.step("Superseded").Status.Approval.ApprovedByHuman {
				t.Fatal("approved stale plan")
			}
		})
	}
}

func TestAdmissionRejectsUntrustedApproval(t *testing.T) {
	f := newPlanFixture(t)
	p := f.simulate()
	for _, tc := range []string{"create", "anonymous", "group", "supplied identity", "change input", "disabled", "stale", "dry run", "mismatched hash"} {
		t.Run(tc, func(t *testing.T) {
			req := approvalRequest(t, p)
			key := f.key
			switch tc {
			case "create":
				req.Operation = admissionv1.Create
			case "anonymous":
				req.UserInfo.Username = "system:anonymous"
			case "group":
				req.UserInfo.Groups = nil
			case "disabled":
				key = nil
			case "dry run":
				v := true
				req.DryRun = &v
			default:
				next := p.DeepCopy()
				next.Spec.Approval.Approved = true
				next.Spec.Approval.ReviewedAnalysisHash = p.Status.AnalysisArtifactHash
				switch tc {
				case "mismatched hash":
					next.Spec.Approval.ReviewedAnalysisHash = p.Spec.Snapshot.Hash
				case "supplied identity":
					next.Spec.Approval.Approver = "another"
				case "change input":
					next.Spec.PolicyRef = "another"
				case "stale":
					next.ResourceVersion = "old"
				}
				raw, err := json.Marshal(next)
				if err != nil {
					t.Fatal(err)
				}
				req.Object.Raw = raw
			}
			r := f.reconciler()
			r.ApprovalKey = key
			if r.MaintenancePlanAdmission()(t.Context(), req).Allowed {
				t.Fatal("accepted invalid request")
			}
		})
	}
}

func TestPolicyInvalidation(t *testing.T) {
	f := newPlanFixture(t)
	var pol v1alpha1.StorageReliabilityPolicy
	f.read("policy", &pol)
	pol.Spec.Mode = "execute"
	pol.Generation++
	if err := f.c.Update(t.Context(), &pol); err != nil {
		t.Fatal(err)
	}
	if _, err := (&PolicyReconciler{Client: f.c}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&pol)}); err != nil {
		t.Fatal(err)
	}
	f.read("policy", &pol)
	if pol.Status.EffectivePolicyHash != "" || !meta.IsStatusConditionFalse(pol.Status.Conditions, "Ready") || !meta.IsStatusConditionTrue(pol.Status.Conditions, "Stalled") {
		t.Fatal(pol.Status)
	}
}

func TestStaleStatusPatch(t *testing.T) {
	f := newPlanFixture(t)
	stale := f.step("Pending")
	current := stale.DeepCopy()
	current.Labels = map[string]string{"new": "value"}
	if err := f.c.Update(t.Context(), current); err != nil {
		t.Fatal(err)
	}
	if err := f.reconciler().phase(t.Context(), stale, "Failed", "Invalid", "invalid"); !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict: %v", err)
	}
	f.step("Simulating")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.reconciler().Reconcile(ctx, f.request); err == nil {
		t.Fatal("ignored cancellation")
	}
	f.step("Simulated")
}

func TestSimulationBindingRejectsRecreatedPolicy(t *testing.T) {
	f := newPlanFixture(t)
	f.step("Pending")
	f.step("Simulating")
	var p v1alpha1.StorageReliabilityPolicy
	f.read("policy", &p)
	if err := f.c.Delete(t.Context(), &p); err != nil {
		t.Fatal(err)
	}
	p.UID = "another-policy"
	p.ResourceVersion = ""
	if err := f.c.Create(t.Context(), &p); err != nil {
		t.Fatal(err)
	}
	if _, err := (&PolicyReconciler{Client: f.c}).Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&p)}); err != nil {
		t.Fatal(err)
	}
	if q := f.step("Superseded"); q.Status.AnalysisArtifactHash != "" {
		t.Fatal("used result for a different object")
	}
}

func TestPlanConcurrentPublication(t *testing.T) {
	f := newPlanFixture(t)
	f.step("Pending")
	f.step("Simulating")
	r := f.reconciler()
	r.Workers = make(chan struct{}, 2)
	results := make(chan error, 2)
	for range 2 {
		go func() { _, err := r.Reconcile(t.Context(), f.request); results <- err }()
	}
	for range 2 {
		if err := <-results; err != nil && !apierrors.IsConflict(err) {
			t.Fatal(err)
		}
	}
	p := f.step("Simulated")
	if _, err := f.store.GetAnalysis(p.Status.AnalysisArtifactHash, artifact.DefaultLimits()); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionRequiresExplicitReview(t *testing.T) {
	f := newPlanFixture(t)
	p := f.simulate()
	req := approvalRequest(t, p)
	request := p.DeepCopy()
	request.Spec.Approval.Approved = true
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	req.Object.Raw = raw
	if f.reconciler().MaintenancePlanAdmission()(t.Context(), req).Allowed {
		t.Fatal("approval accepted without reviewed hash")
	}
}

func TestReviewRejectsStaleInputs(t *testing.T) {
	for _, kind := range []string{"current", "uid", "hash", "expired", "config drift", "missing snapshot", "corrupt analysis", "replaced input", "cancelled"} {
		t.Run(kind, func(t *testing.T) {
			f := newPlanFixture(t)
			p := f.simulate()
			uid, hash := string(p.UID), p.Status.AnalysisArtifactHash
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch kind {
			case "cancelled":
				cancel()
			case "uid":
				uid = "previous"
			case "hash":
				hash = p.Spec.Snapshot.Hash
			case "expired":
				f.now = f.now.Add(time.Minute)
			case "config drift":
				var cm corev1.ConfigMap
				f.read("action", &cm)
				cm.Data["action.json"] += " "
				if err := f.c.Update(t.Context(), &cm); err != nil {
					t.Fatal(err)
				}
			case "missing snapshot":
				if err := f.store.Delete(p.Spec.Snapshot.Hash); err != nil {
					t.Fatal(err)
				}
			case "corrupt analysis":
				path, err := f.store.Path(hash)
				if err != nil {
					t.Fatal(err)
				}
				file := filepath.Join(path, artifact.AnalysisFile)
				if err := os.Chmod(file, 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(file, []byte("{}"), 0600); err != nil {
					t.Fatal(err)
				}
			case "replaced input":
				other, err := f.store.GetAnalysis(hash, artifact.DefaultLimits())
				if err != nil {
					t.Fatal(err)
				}
				other.Input.Actions[0].ResourceID = "1"
				m, err := f.store.PutAnalysis(other)
				if err != nil {
					t.Fatal(err)
				}
				hash = m.ContentHash
				p.Status.AnalysisArtifactHash = hash
				if err := f.c.Status().Update(t.Context(), p); err != nil {
					t.Fatal(err)
				}
			}
			r := f.reconciler()
			assessed, assessmentErr := r.ReviewAssessment(ctx, f.request.NamespacedName, uid, hash)
			if kind == "current" {
				if assessmentErr != nil || assessed.UID != uid || assessed.Hash != hash || len(assessed.Checks) == 0 || assessed.Feasible != p.Status.FeasibleByModel {
					t.Fatal(assessed, assessmentErr)
				}
			} else if assessmentErr == nil {
				t.Fatal("stale assessment")
			}
			m, err := r.ReviewAnalysis(ctx, f.request.NamespacedName, uid, hash)
			if kind == "current" {
				if err != nil || m.ContentHash != hash {
					t.Fatal("current review unavailable", err)
				}
			} else if err == nil {
				t.Fatal("unsafe review accepted")
			}
			if kind != "uid" && kind != "hash" {
				response := r.MaintenancePlanAdmission()(ctx, approvalRequest(t, p))
				if response.Allowed != (kind == "current") {
					t.Fatal("admission mismatch", response.Result)
				}
			}
		})
	}
}
