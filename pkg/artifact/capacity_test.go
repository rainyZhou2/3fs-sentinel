package artifact

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestVolumeAndInventory(t *testing.T) {
	for _, c := range [][3]uint64{{1, 0, 0}, {0, 0, 1}, {1, 2, 1}, {math.MaxUint64, 1, 2}} {
		if _, err := volumeBytes(c[0], c[1], c[2]); err == nil {
			t.Fatalf("accepted %v", c)
		}
	}
	if v, err := volumeBytes(5, 0, 4096); err != nil || v.AvailableBytes != 0 || v.TotalBytes != 20480 {
		t.Fatal(v, err)
	}
	store := Store{Root: t.TempDir()}
	snap, err := store.PutSnapshot(fixture())
	if err != nil {
		t.Fatal(err)
	}
	value := buildAnalysis(t, snap.ContentHash)
	analysis, err := store.PutAnalysis(&value)
	if err != nil {
		t.Fatal(err)
	}
	pins := map[string]struct{}{}
	var bytes uint64
	for _, m := range []Manifest{snap, analysis} {
		pins[m.ContentHash] = struct{}{}
		path, err := store.Path(m.ContentHash)
		if err != nil {
			t.Fatal(err)
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			stat, err := entry.Info()
			if err != nil {
				t.Fatal(err)
			}
			bytes += uint64(stat.Size())
		}
	}
	cutoff := time.Now().Add(-time.Hour)
	stage := filepath.Join(store.Root, "objects", ".incoming-123")
	if err := os.Mkdir(stage, 0700); err != nil {
		t.Fatal(err)
	}
	old := cutoff.Add(-time.Hour).Truncate(time.Second)
	if err := os.Chtimes(stage, old, old); err != nil {
		t.Fatal(err)
	}
	got, err := store.Inventory(t.Context(), cutoff, pins)
	if err != nil || got.ProtectedObjects != 2 || got.ProtectedBytes != bytes || got.ExpiredObjects != 1 || !got.OldestUnprotected.Equal(old) {
		t.Fatal(got, err)
	}
	if got, err := store.Inventory(t.Context(), time.Time{}, pins); err != nil || got.ExpiredObjects != 0 {
		t.Fatal(got, err)
	}
	for _, bad := range []map[string]struct{}{nil, {"invalid": {}}, {"sha256:" + strings.Repeat("1", 64): {}}} {
		if _, err := store.Inventory(t.Context(), cutoff, bad); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := store.Inventory(ctx, cutoff, pins); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	overwrite(t, filepath.Join(store.Root, "objects", analysis.ContentHash, AnalysisFile), []byte("bad"))
	if _, err := store.Inventory(t.Context(), cutoff, pins); err == nil {
		t.Fatal("counted truncated pinned analysis")
	}
}

func TestReadPinsControlledInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pins.json")
	h := "sha256:" + strings.Repeat("9", 64)
	valid := fmt.Sprintf(`{"version":"v1","hashes":[%q]}`, h)
	for _, s := range []string{"", strings.Repeat("x", 1<<20+1), `{"version":"v2","hashes":[]}`, `{"version":"v1","hashes":null}`, `{"version":"v1","hashes":["bad"]}`, `{"version":"v1","hashes":[],"extra":0}`, `{"version":"v1","hashes":[],"hashes":[]}`, fmt.Sprintf(`{"version":"v1","hashes":[%q,%q]}`, h, h)} {
		if err := os.WriteFile(path, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadPins(path); err == nil {
			t.Fatal("accepted invalid pins")
		}
	}
	if err := os.WriteFile(path, []byte(valid), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "projection")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	pins, err := ReadPins(link)
	if _, ok := pins[h]; err != nil || !ok {
		t.Fatal(pins, err)
	}
	if err := os.Chmod(path, 0660); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadPins(link); err == nil {
		t.Fatal("accepted group-writable pin input")
	}
}

func TestInterruptedPublicationAndSharedVolumeRecovery(t *testing.T) {
	store := Store{Root: t.TempDir()}
	current := fixture()
	m, err := store.PutSnapshot(current)
	if err != nil {
		t.Fatal(err)
	}
	path, err := store.Path(m.ContentHash)
	if err != nil {
		t.Fatal(err)
	}
	for _, fault := range []error{syscall.ENOSPC, syscall.EROFS, context.Canceled} {
		_, err := store.put(func(staging string) (Manifest, error) {
			if err := os.Mkdir(staging, 0700); err != nil {
				return Manifest{}, err
			}
			if err := os.WriteFile(filepath.Join(staging, ManifestFile), []byte("partial"), 0600); err != nil {
				return Manifest{}, err
			}
			return Manifest{}, &os.PathError{Op: "write", Path: staging, Err: fault}
		})
		if !errors.Is(err, fault) {
			t.Fatalf("lost publication error %v", err)
		}
		if entries, err := os.ReadDir(filepath.Dir(path)); err != nil || len(entries) != 1 || entries[0].Name() != m.ContentHash {
			t.Fatal(entries, err)
		}
		if _, _, err := store.GetSnapshot(m.ContentHash, DefaultLimits()); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now().Add(-time.Hour)
	// Simulate a second process trying to prune while publication owns LOCK_SH.
	renewed, err := store.put(func(staging string) (Manifest, error) {
		second := Store{Root: store.Root}
		if n, err := second.Prune(t.Context(), cutoff, map[string]struct{}{}, 1); n != 0 || !errors.Is(err, syscall.EWOULDBLOCK) {
			return Manifest{}, fmt.Errorf("unexpected retention during renewal %d %v", n, err)
		}
		return WriteSnapshot(staging, current)
	})
	if err != nil || renewed.ContentHash != m.ContentHash {
		t.Fatal(renewed, err)
	}
	if n, err := store.Prune(t.Context(), cutoff, map[string]struct{}{}, 1); n != 0 || err != nil {
		t.Fatalf("deleted renewed snapshot %d %v", n, err)
	}
	if _, _, err := store.GetSnapshot(m.ContentHash, DefaultLimits()); err != nil {
		t.Fatal(err)
	}
}
