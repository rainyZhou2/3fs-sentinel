package controller

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	api "github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	corev1 "k8s.io/api/core/v1"
	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	extv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"
)

type upgradeState struct {
	Cluster      api.StorageCluster
	Policy       api.StorageReliabilityPolicy
	Action       corev1.ConfigMap
	Plan         api.StorageMaintenancePlan
	Simulator    string
	AnalysisHash string
}

func checkStoredFields(t *testing.T, resource string, object any) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "crd", "bases", "storage.3fsrf.io_"+resource+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var crd extv1.CustomResourceDefinition
	if err := yaml.UnmarshalStrict(raw, &crd); err != nil {
		t.Fatal(err)
	}
	if crd.Spec.Group != api.GroupVersion.Group || crd.Spec.Names.Plural != resource || len(crd.Spec.Versions) != 1 {
		t.Fatalf("unexpected CRD %s", resource)
	}
	v := crd.Spec.Versions[0]
	if v.Name != api.GroupVersion.Version || !v.Served || !v.Storage || v.Subresources == nil || v.Subresources.Status == nil || v.Schema == nil || v.Schema.OpenAPIV3Schema == nil {
		t.Fatalf("invalid storage contract for %s", resource)
	}
	var converted ext.JSONSchemaProps
	if err := extv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(v.Schema.OpenAPIV3Schema, &converted, nil); err != nil {
		t.Fatal(err)
	}
	s, err := schema.NewStructural(&converted)
	if err != nil {
		t.Fatal(err)
	}
	if problems := schema.ValidateStructural(field.NewPath("schema"), s); len(problems) > 0 {
		t.Fatal(problems)
	}
	data, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(data, &body); err != nil {
		t.Fatal(err)
	}
	if removed := pruning.PruneWithOptions(body, s, true, schema.UnknownFieldPathOptions{TrackUnknownFieldPaths: true}); len(removed) > 0 {
		t.Fatalf("%s would prune %v", resource, removed)
	}
}

func TestUpgradeMatrix(t *testing.T) {
	dir, mode := os.Getenv("MATRIX_INPUT"), os.Getenv("MATRIX_STEP")
	if !filepath.IsAbs(dir) {
		t.Fatal("expected isolated matrix directory")
	}
	f := newPlanFixture(t)
	var state upgradeState
	file := filepath.Join(dir, "objects.json")
	key := filepath.Join(dir, "approval-key")
	store := artifact.Store{Root: filepath.Join(dir, "artifacts")}
	if mode == "produce" {
		f.read("cluster", &state.Cluster)
		f.read("policy", &state.Policy)
		f.read("action", &state.Action)
		snapshot, _, err := f.store.GetSnapshot(state.Cluster.Status.LatestSnapshotHash, artifact.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		if _, err = store.PutSnapshot(snapshot); err != nil {
			t.Fatal(err)
		}
		f.store = store
		state.Plan = *f.signed(f.simulate())
		result, err := store.GetAnalysis(state.Plan.Status.AnalysisArtifactHash, artifact.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		state.Simulator = result.SimulatorVersion
		state.AnalysisHash, err = model.CanonicalHash(result)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, data, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(key, f.key, 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatal(err)
	}
	checkStoredFields(t, "storageclusters", &state.Cluster)
	checkStoredFields(t, "storagereliabilitypolicies", &state.Policy)
	checkStoredFields(t, "storagemaintenanceplans", &state.Plan)
	// A restored signed request must be re-evaluated with the consumer's
	// simulator and policy. Historical wall time is frozen at the approval.
	f.now = state.Plan.Spec.Snapshot.ObservedAt.Time
	f.store = store
	f.c = fake.NewClientBuilder().WithScheme(f.c.Scheme()).WithStatusSubresource(&state.Plan, &state.Policy, &state.Cluster).WithObjects(&state.Plan, &state.Policy, &state.Cluster, &state.Action).Build()
	if mode != "rotated" {
		f.key, err = os.ReadFile(key)
		if err != nil {
			t.Fatal(err)
		}
	}
	if verifiedApproval(f.key, &state.Plan, f.now) != (mode != "rotated") {
		t.Fatal("unexpected approval proof verification")
	}
	phase, reason := "Superseded", "InputsChanged"
	switch mode {
	case "matching":
		phase, reason = "Approved", "RecommendationApproved"
	case "rotated":
		reason = "UntrustedApproval"
	case "mixed":
	default:
		t.Fatal("unknown matrix step")
	}
	result := f.step(phase)
	c := result.Status.Conditions
	if len(c) != 1 || c[0].Reason != reason || result.Status.Approval.ApprovedByHuman != (mode == "matching") || result.Status.AcceptedByMgmtd || result.Status.ObservedInCluster || result.Status.PerformanceValidated {
		t.Fatal("unexpected review result", phase, c)
	}
}
