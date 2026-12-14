package artifact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Store struct{ Root string }

var stagingPattern = regexp.MustCompile(`^\.(incoming|retired)-[0-9]+$`)

func (s Store) PutSnapshot(v *model.ClusterSnapshot) (Manifest, error) {
	return s.put(func(dir string) (Manifest, error) { return WriteSnapshot(dir, v) })
}

func (s Store) PutAnalysis(a *model.AnalysisBundle) (Manifest, error) {
	return s.put(func(dir string) (Manifest, error) { return WriteAnalysis(dir, a) })
}

func (s Store) objects(create bool) (string, error) {
	if strings.TrimSpace(s.Root) == "" {
		return "", fmt.Errorf("artifact root is required")
	}
	dir := filepath.Join(s.Root, "objects")
	for _, p := range []string{filepath.Clean(s.Root), dir} {
		if create {
			if err := os.MkdirAll(p, 0700); err != nil {
				return "", err
			}
		}
		info, err := os.Lstat(p)
		if err != nil && !create && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		if !info.IsDir() {
			return "", fmt.Errorf("invalid artifact directory")
		}
	}
	return dir, nil
}

func (s Store) Path(hash string) (string, error) {
	if !hashPattern.MatchString(hash) {
		return "", fmt.Errorf("invalid artifact hash")
	}
	dir, err := s.objects(false)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, hash), nil
}

// A shared lock protects active staging directories and reused artifacts
// until publication or renewal finishes. Readers remain lock-free.
func lockObjects(dir string, mode int) (*os.File, error) {
	file, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), mode|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("lock artifact store: %w", err), file.Close())
	}
	return file, nil
}

func (s Store) put(write func(string) (Manifest, error)) (m Manifest, err error) {
	dir, err := s.objects(true)
	if err != nil {
		return Manifest{}, err
	}
	lock, err := lockObjects(dir, syscall.LOCK_SH)
	if err != nil {
		return Manifest{}, err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	staging, err := os.MkdirTemp(dir, ".incoming-*")
	if err != nil {
		return Manifest{}, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(staging)) }()
	incoming := filepath.Join(staging, "content")
	m, err = write(incoming)
	if err != nil {
		return Manifest{}, err
	}
	destination, err := s.Path(m.ContentHash)
	if err != nil {
		return Manifest{}, err
	}
	if err := os.Rename(incoming, destination); err == nil {
		return m, syncDirectory(dir)
	} else if !errors.Is(err, syscall.ENOTEMPTY) && !errors.Is(err, os.ErrExist) {
		return Manifest{}, fmt.Errorf("publish artifact: %w", err)
	}
	if m.APIVersion == model.SnapshotAPIVersion {
		_, _, err = s.GetSnapshot(m.ContentHash, DefaultLimits())
	} else {
		_, err = s.GetAnalysis(m.ContentHash, DefaultLimits())
	}
	if err != nil {
		return Manifest{}, fmt.Errorf("invalid existing artifact: %w", err)
	}
	now := time.Now()
	return m, os.Chtimes(destination, now, now)
}

func (s Store) GetSnapshot(hash string, limits Limits) (*model.ClusterSnapshot, Manifest, error) {
	p, err := s.Path(hash)
	if err != nil {
		return nil, Manifest{}, err
	}
	v, m, err := ReadSnapshot(p, limits)
	if err != nil {
		return nil, Manifest{}, err
	}
	if m.ContentHash != hash {
		return nil, Manifest{}, fmt.Errorf("snapshot content address mismatch")
	}
	return v, m, nil
}

func (s Store) GetAnalysis(hash string, limits Limits) (*model.AnalysisBundle, error) {
	a, _, err := s.GetAnalysisWithManifest(hash, limits)
	return a, err
}

func (s Store) GetAnalysisWithManifest(hash string, limits Limits) (*model.AnalysisBundle, Manifest, error) {
	p, err := s.Path(hash)
	if err != nil {
		return nil, Manifest{}, err
	}
	a, m, err := ReadAnalysisWithManifest(p, limits)
	if err != nil {
		return nil, Manifest{}, err
	}
	if m.ContentHash != hash {
		return nil, Manifest{}, fmt.Errorf("analysis content address mismatch")
	}
	return a, m, nil
}

func (s Store) Delete(hash string) error {
	path, err := s.Path(hash)
	if err != nil {
		return err
	}
	lock, err := lockObjects(filepath.Dir(path), syscall.LOCK_EX)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer lock.Close()
	return retire(path, hash)
}

func retire(path, hash string) error {
	m, err := loadManifest(path, DefaultLimits(), true)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if _, statErr := os.Lstat(path); errors.Is(statErr, os.ErrNotExist) {
				return nil
			}
		}
		return err
	}
	if m.ContentHash != hash {
		return fmt.Errorf("refusing to delete mismatched artifact")
	}
	dir := filepath.Dir(path)
	trash, err := os.MkdirTemp(dir, ".retired-*")
	if err != nil {
		return err
	}
	if err := os.Rename(path, filepath.Join(trash, "content")); err != nil {
		return errors.Join(err, os.Remove(trash))
	}
	return errors.Join(os.RemoveAll(trash), syncDirectory(dir))
}

// Prune uses local publication time. Callers supply both snapshot and analysis
// hashes for all active references in this store.
func (s Store) Prune(ctx context.Context, before time.Time, protected map[string]struct{}, maxDeletes int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if before.IsZero() || before.After(time.Now()) || maxDeletes <= 0 || protected == nil {
		return 0, fmt.Errorf("invalid retention policy or missing pin set")
	}
	for hash := range protected {
		if !hashPattern.MatchString(hash) {
			return 0, fmt.Errorf("invalid protected artifact hash")
		}
	}
	dir, err := s.objects(false)
	if err != nil {
		return 0, err
	}
	entries, err := os.Open(dir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer entries.Close()
	count, scanned := 0, 0
	for count < maxDeletes {
		batch, err := entries.ReadDir(128)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return count, err
		}
		scanned += len(batch)
		if scanned > maxInventoryEntries {
			return count, errors.New("artifact retention entry budget exceeded")
		}
		for _, entry := range batch {
			if err := ctx.Err(); err != nil {
				return count, err
			}
			hash := entry.Name()
			temporary := stagingPattern.MatchString(hash)
			if !entry.IsDir() || (!temporary && !hashPattern.MatchString(hash)) {
				continue
			}
			if _, pinned := protected[hash]; pinned {
				continue
			}
			path := filepath.Join(dir, hash)
			info, err := entry.Info()
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return count, err
			}
			if !info.ModTime().Before(before) {
				continue
			}
			lock, err := lockObjects(dir, syscall.LOCK_EX)
			if err != nil {
				return count, err
			}
			current, err := os.Lstat(path)
			if ctx.Err() != nil {
				return count, errors.Join(ctx.Err(), lock.Close())
			}
			if err == nil && os.SameFile(current, info) && current.ModTime().Before(before) {
				if temporary {
					err = errors.Join(os.RemoveAll(path), syncDirectory(dir))
				} else {
					err = retire(path, hash)
				}
				if err == nil {
					count++
				}
			} else if errors.Is(err, os.ErrNotExist) {
				err = nil
			}
			if err = errors.Join(err, lock.Close()); err != nil {
				return count, err
			}
			if count >= maxDeletes {
				break
			}
		}
	}
	return count, nil
}
