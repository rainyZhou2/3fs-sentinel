package cli

import (
	"encoding/json"
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCapacityPreflight(t *testing.T) {
	dir, m := cliSnapshot(t, time.Now())
	snapshot, _, err := artifact.ReadSnapshot(dir, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	store := artifact.Store{Root: t.TempDir()}
	if _, err := store.PutSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	pin := writePlan(t, fmt.Sprintf(`{"version":"v1","hashes":[%q]}`, m.ContentHash))
	args := []string{"capacity", "--input", dir, "--interval", "120s", "--artifact-root", store.Root, "--pins-file", pin, "--available-bytes", "0"}
	var r capacityReport
	if err := json.Unmarshal(runCLI(t, 10, args...), &r); err != nil {
		t.Fatal(err)
	}
	if r.Fits || len(r.Blockers) == 0 || r.Blockers[0] != "InsufficientSpace" || r.Inventory == nil || r.Inventory.ProtectedObjects != 1 || r.Volume == nil || r.Volume.TotalBytes == 0 || r.SnapshotHash != m.ContentHash || r.AvailableBytes != 0 || r.ShortfallBytes != r.RequiredFreeBytes {
		t.Fatalf("unexpected report %+v", r)
	}
	var n uint64
	for _, s := range m.Sections {
		if v, ok := r.Sections[s.Name]; !ok || v != uint64(s.Bytes) {
			t.Fatalf("missing section %s", s.Name)
		}
		n += uint64(s.Bytes)
	}
	stat, err := os.Stat(filepath.Join(dir, artifact.ManifestFile))
	if err != nil {
		t.Fatal(err)
	}
	size := n + uint64(stat.Size())
	if r.SectionBytes != n || r.ManifestBytes != uint64(stat.Size()) || r.Inventory.ProtectedBytes != size || r.RequiredFreeBytes != 5049*size || r.RequiredIncludingProtected == nil || *r.RequiredIncludingProtected != 5050*size {
		t.Fatalf("incorrect pin accounting %+v", r)
	}
	var budget capacityReport
	if err := json.Unmarshal(runCLI(t, 0, "capacity", "--input", dir, "--interval", "120s", "--reserve-bytes", "5", "--available-bytes", fmt.Sprint(r.RequiredFreeBytes+5)), &budget); err != nil {
		t.Fatal(err)
	}
	if !budget.Fits || budget.ShortfallBytes != 0 || budget.RequiredFreeBytes != r.RequiredFreeBytes+5 || budget.Inventory != nil || budget.RequiredIncludingProtected != nil || budget.Volume != nil || len(budget.Limitations) == 0 {
		t.Fatalf("unexpected unmeasured budget %+v", budget)
	}
	if _, _, err := store.GetSnapshot(m.ContentHash, artifact.DefaultLimits()); err != nil {
		t.Fatal(err)
	}
}

func TestCapacityNoWritesAndInputFailures(t *testing.T) {
	dir, _ := cliSnapshot(t, time.Now())
	base := []string{"capacity", "--input", dir, "--interval", "1m"}
	for _, flags := range [][]string{{}, {"--available-bytes", "-1"}, {"--available-bytes", "1", "--timeout", "0"}, {"--available-bytes", "1", "--retention", "0h"}, {"--available-bytes", "1", "--reserve-bytes", "18446744073709551615"}, {"--available-bytes", "1", "--pins-file", "uncontrolled"}, {"--artifact-root", ""}} {
		runCLI(t, 2, append(base, flags...)...)
	}
	root := t.TempDir()
	runCLI(t, 10, append(base, "--artifact-root", root, "--available-bytes", "0")...)
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("store modified %v %v", entries, err)
	}
	file := filepath.Join(dir, artifact.ClusterFile)
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 1
	if err := os.Chmod(file, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	runCLI(t, 3, append(base, "--available-bytes", "0")...)
}
