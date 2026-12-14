package artifact

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestConcurrentPublicationAndRetention(t *testing.T) {
	store := Store{Root: t.TempDir()}
	f := fixture()
	var wg sync.WaitGroup
	hashes := make(chan string, 4)
	for i := 0; i < cap(hashes); i++ {
		wg.Go(func() {
			m, err := store.PutSnapshot(f)
			if err != nil {
				t.Error(err)
				return
			}
			hashes <- m.ContentHash
		})
	}
	wg.Wait()
	close(hashes)
	snapshotHash := <-hashes
	if snapshotHash == "" {
		t.Fatal("no snapshot published")
	}
	for h := range hashes {
		if h != snapshotHash {
			t.Fatal("hash mismatch")
		}
	}
	a := buildAnalysis(t, snapshotHash)
	m, err := store.PutAnalysis(&a)
	if err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour)
	for _, hash := range []string{m.ContentHash, snapshotHash} {
		path, err := store.Path(hash)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cutoff := time.Now().Add(-time.Hour)
	pins := map[string]struct{}{snapshotHash: {}}
	if n, err := store.Prune(ctx, cutoff, pins, 1); !errors.Is(err, context.Canceled) || n != 0 {
		t.Fatal(n, err)
	}
	if got, err := store.GetAnalysis(m.ContentHash, DefaultLimits()); err != nil || got.Input.Policy.BaselineWindow != a.Input.Policy.BaselineWindow {
		t.Fatal(err)
	}
	if n, err := store.Prune(t.Context(), cutoff, pins, 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err := store.GetAnalysis(m.ContentHash, DefaultLimits()); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("expired analysis still readable", err)
	}
	if _, _, err := store.GetSnapshot(snapshotHash, DefaultLimits()); err != nil {
		t.Fatal(err)
	}
}

func TestStoreRejectsSymlinkToObjects(t *testing.T) {
	store := Store{Root: t.TempDir()}
	if err := os.Symlink(t.TempDir(), filepath.Join(store.Root, "objects")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutSnapshot(fixture()); err == nil {
		t.Fatal("published outside root")
	}
}

func TestPublishedFilesAreReadOnly(t *testing.T) {
	store := Store{Root: t.TempDir()}
	m, err := store.PutSnapshot(fixture())
	if err != nil {
		t.Fatal(err)
	}
	path, err := store.Path(m.ContentHash)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0400 {
			t.Errorf("unsafe permissions for %s: %v", entry.Name(), info.Mode())
		}
	}
	if err := store.Delete(m.ContentHash); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(m.ContentHash); err != nil {
		t.Fatal("non-idempotent delete", err)
	}
}

func TestRejectLinkedStoreBeforeMkdir(t *testing.T) {
	outside := t.TempDir()
	store := Store{Root: filepath.Join(t.TempDir(), "store")}
	if err := os.Symlink(outside, store.Root); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutSnapshot(fixture()); err == nil {
		t.Fatal("symlink accepted")
	}
	if _, err := os.Lstat(filepath.Join(outside, "objects")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("created directory outside store")
	}
}

func TestRetentionRespectsStagingAndBudget(t *testing.T) {
	store := Store{Root: t.TempDir()}
	m, err := store.PutSnapshot(fixture())
	if err != nil {
		t.Fatal(err)
	}
	path, err := store.Path(m.ContentHash)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Dir(path)
	old := time.Now().Add(-2 * time.Hour)
	for _, name := range []string{".incoming-12345", ".retired-12345", "unmanaged"} {
		p := filepath.Join(dir, name)
		if err := os.Mkdir(p, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, old, old); err != nil {
			t.Fatal(err)
		}
	}
	for _, expected := range []int{1, 1, 0} {
		removed, err := store.Prune(t.Context(), time.Now().Add(-time.Hour), map[string]struct{}{}, 1)
		if err != nil || removed != expected {
			t.Fatalf("removed=%d, expected=%d, err=%v", removed, expected, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "unmanaged")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.GetSnapshot(m.ContentHash, DefaultLimits()); err != nil {
		t.Fatal(err)
	}
}
