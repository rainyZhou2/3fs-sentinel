package artifact

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
)

func fixture() *model.ClusterSnapshot {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	q := model.DataQuality{Source: "test", ObservedAt: now, StaleAfter: now.Add(time.Minute), Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}
	return &model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "east", ConfigVersion: "7", CreatedAt: now, ObservedAt: now, Quality: q, Capabilities: model.CapabilitySet{ConfigVersion: "7", ChainVersionCapture: true}, Nodes: []model.ServiceNode{{ID: "node1", Role: "STORAGE", ConfigVersion: "7", Quality: q}}, Targets: []model.Target{{ID: "target1", NodeID: "node1", RawPublicState: "SERVING", State: model.Serving, Quality: q}}, Chains: []model.Chain{{ID: "chain1", Version: "2", OrderedTargetIDs: []string{"target1"}, Quality: q}}, ChainTables: []model.ChainTable{{ID: "table1", Version: "4", ChainIDs: []string{"chain1"}, Quality: q}}}
}

func overwrite(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func readData(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRejectCorruptSnapshot(t *testing.T) {
	for _, kind := range []string{"cluster", "symlink", "duplicate manifest key", "missing cluster section", "metadata mismatch", "wrong path", "wrong required", "wrong parser", "oversize manifest", "trailing row", "unexpected file"} {
		t.Run(kind, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "snapshot")
			m, err := WriteSnapshot(dir, fixture())
			if err != nil {
				t.Fatal(err)
			}
			limits := DefaultLimits()
			nodes, _ := m.Section("nodes")
			path := filepath.Join(dir, nodes.Path)
			manifest := filepath.Join(dir, ManifestFile)
			update := false
			switch kind {
			case "cluster":
				p := filepath.Join(dir, ClusterFile)
				overwrite(t, p, bytes.ReplaceAll(readData(t, p), []byte("TopologyDerived"), []byte("Corrupted")))
			case "symlink":
				outside := filepath.Join(filepath.Dir(dir), "outside")
				if err := os.Rename(path, outside); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(outside, path); err != nil {
					t.Fatal(err)
				}
			case "duplicate manifest key":
				overwrite(t, manifest, bytes.Replace(readData(t, manifest), []byte("{"), []byte(`{"clusterId":"east",`), 1))
			case "oversize manifest":
				data := readData(t, manifest)
				limits.MaxManifestBytes = int64(len(data))
				overwrite(t, manifest, append(data, []byte("      ")...))
			case "unexpected file":
				if err := os.WriteFile(filepath.Join(dir, "untracked"), []byte("x"), 0600); err != nil {
					t.Fatal(err)
				}
			default:
				update = true
				switch kind {
				case "wrong parser":
					m.ParserVersion = "unexpected"
				case "metadata mismatch":
					m.ClusterID = "other"
				case "missing cluster section":
					for i, sec := range m.Sections {
						if sec.Name == "cluster" {
							m.Sections = append(m.Sections[:i], m.Sections[i+1:]...)
							break
						}
					}
				default:
					for i := range m.Sections {
						sec := &m.Sections[i]
						if sec.Name != "nodes" {
							continue
						}
						switch kind {
						case "wrong path":
							sec.Path = "./nodes.jsonl"
						case "wrong required":
							sec.Required = false
						case "trailing row":
							overwrite(t, path, append(bytes.TrimSpace(readData(t, path)), []byte(" {}\n")...))
							sec.SHA256, sec.Bytes, err = fileHash(path)
							if err != nil {
								t.Fatal(err)
							}
						}
					}
				}
			}
			if update {
				m.ContentHash, err = model.CanonicalHash(manifestWithoutHash(m))
				if err != nil {
					t.Fatal(err)
				}
				data, err := json.Marshal(m)
				if err != nil {
					t.Fatal(err)
				}
				overwrite(t, manifest, data)
			}
			if _, _, err := ReadSnapshot(dir, limits); err == nil {
				t.Fatal("corrupt artifact accepted")
			}
		})
	}
}

func TestSnapshotAddressAndDeterminism(t *testing.T) {
	s := Store{Root: t.TempDir()}
	f := fixture()
	f.MissingData = []model.MissingData{{Source: "a", Field: "x", Resource: "1", Reason: "1"}, {Source: "a", Field: "x", Resource: "1", Reason: "2"}}
	m, err := s.PutSnapshot(f)
	if err != nil {
		t.Fatal(err)
	}
	f.MissingData[0], f.MissingData[1] = f.MissingData[1], f.MissingData[0]
	n, err := s.PutSnapshot(f)
	if err != nil || m.ContentHash != n.ContentHash {
		t.Errorf("unstable hash: %v", err)
	}
	f.Quality.Confidence = "Degraded"
	changed, err := s.PutSnapshot(f)
	if err != nil || changed.ContentHash == m.ContentHash {
		t.Errorf("metadata not hashed: %v", err)
	}
	path, err := s.Path(m.ContentHash)
	if err != nil {
		t.Fatal(err)
	}
	hash := "sha256:" + strings.Repeat("f", 64)
	wrong, err := s.Path(hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, wrong); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.GetSnapshot(hash, DefaultLimits()); err == nil {
		t.Error("wrong object accepted")
	}
}

func buildAnalysis(t *testing.T, hash string) model.AnalysisBundle {
	t.Helper()
	f := fixture()
	p := model.DefaultPolicy("east")
	ph, err := model.CanonicalHash(p)
	if err != nil {
		t.Fatal(err)
	}
	a, err := (simulator.Simulator{}).Simulate(t.Context(), f, model.SimulationInput{SnapshotHash: hash, ChainConfigVersion: f.ConfigVersion, SimulatorVersion: simulator.Version, PolicyHash: ph, Policy: p, Actions: []model.Action{{Type: model.FailNode, ResourceID: "node1"}}})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestRejectMismatchedAnalysis(t *testing.T) {
	for _, kind := range []string{"hash", "version", "api", "policy", "config", "claim", "seed", "actions"} {
		t.Run(kind, func(t *testing.T) {
			a := buildAnalysis(t, "sha256:"+strings.Repeat("a", 64))
			switch kind {
			case "hash":
				a.Input.SnapshotHash = "other"
			case "version":
				a.SimulatorVersion = "different"
				a.Input.SimulatorVersion = "different"
			case "api":
				a.APIVersion = model.SnapshotAPIVersion
			case "policy":
				a.Input.Policy.BaselineWindow++
			case "config":
				a.ChainConfigVersion = "other"
			case "claim":
				a.ChunkLevelVerified = true
			case "actions":
				a.Input.Actions = make([]model.Action, 257)
				for i := range a.Input.Actions {
					a.Input.Actions[i] = model.Action{Type: model.FailNode, ResourceID: "node1"}
				}
			case "seed":
				a.Seed++
			}
			if _, err := WriteAnalysis(filepath.Join(t.TempDir(), "analysis"), &a); err == nil {
				t.Fatal("invalid analysis published")
			}
		})
	}
}

func TestManifestRejectsMissingOrSubstitutedSection(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "snapshot")
	if _, err := WriteSnapshot(dir, fixture()); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, ClusterFile)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadManifest(dir, DefaultLimits()); err == nil {
		t.Fatal("accepted directory as section")
	}
}

func TestReadBoundsRejectPartialSnapshots(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "snapshot")
	f := fixture()
	f.Nodes = append(f.Nodes, model.ServiceNode{ID: "node2", ConfigVersion: "7"})
	if _, err := WriteSnapshot(dir, f); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Limits){
		func(l *Limits) { l.MaxRows = 1 },
		func(l *Limits) { l.MaxSectionBytes = 1 },
		func(l *Limits) { l.MaxRecordBytes = 1 },
		func(l *Limits) { l.MaxManifestBytes = 1 },
		func(l *Limits) { l.MaxRecordBytes = -1 },
	} {
		limits := DefaultLimits()
		change(&limits)
		if got, _, err := ReadSnapshot(dir, limits); err == nil || got != nil {
			t.Fatal("accepted invalid limits or exposed partial snapshot", limits)
		}
	}
}

func TestStoreBaselineAnalysis(t *testing.T) {
	f := fixture()
	p := model.DefaultPolicy(f.ClusterID)
	ph, err := model.CanonicalHash(p)
	if err != nil {
		t.Fatal(err)
	}
	a, err := (simulator.Simulator{}).Simulate(t.Context(), f, model.SimulationInput{SnapshotHash: "sha256:" + strings.Repeat("2", 64), ChainConfigVersion: f.ConfigVersion, PolicyHash: ph, Policy: p, SimulatorVersion: simulator.Version})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "baseline")
	if _, err := WriteAnalysis(dir, &a); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadAnalysis(dir, DefaultLimits()); err != nil {
		t.Fatal(err)
	}
}

func TestRetentionOfPriorSimulator(t *testing.T) {
	for _, version := range []string{"recovery-v2", "recovery-v3", "maintenance-v5"} {
		t.Run(version, func(t *testing.T) { testRetentionOfVersion(t, version) })
	}
}

func testRetentionOfVersion(t *testing.T, version string) {
	store := Store{Root: t.TempDir()}
	a := buildAnalysis(t, "sha256:"+strings.Repeat("1", 64))
	a.SimulatorVersion = version
	a.Input.SimulatorVersion = a.SimulatorVersion
	dir := filepath.Join(store.Root, "legacy")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, AnalysisFile)
	if err := writeJSON(file, &a); err != nil {
		t.Fatal(err)
	}
	digest, n, err := fileHash(file)
	if err != nil {
		t.Fatal(err)
	}
	m := analysisManifest(&a, Section{Name: "analysis", Path: AnalysisFile, SHA256: digest, Rows: 1, Bytes: n, Required: true})
	m.ContentHash, err = model.CanonicalHash(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(dir, ManifestFile), m); err != nil {
		t.Fatal(err)
	}
	path, err := store.Path(m.ContentHash)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir, path); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadAnalysis(path, DefaultLimits()); err == nil {
		t.Fatal("prior simulator analysis accepted for review")
	}
	cutoff := time.Now().Add(-time.Hour)
	pins := map[string]struct{}{m.ContentHash: {}}
	if count, err := store.Prune(t.Context(), cutoff, pins, 1); err != nil || count != 0 {
		t.Fatal(count, err)
	}
	delete(pins, m.ContentHash)
	if count, err := store.Prune(t.Context(), cutoff, pins, 1); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("unreferenced prior analysis retained", err)
	}
}
