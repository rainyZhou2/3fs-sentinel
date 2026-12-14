package artifact

import (
	"context"
	"errors"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

type Volume struct {
	TotalBytes     uint64 `json:"totalBytes"`
	AvailableBytes uint64 `json:"availableBytes"`
	ReadOnly       bool   `json:"readOnly"`
}

func volumeBytes(blocks, available, blockSize uint64) (Volume, error) {
	hi, total := bits.Mul64(blocks, blockSize)
	if hi != 0 || total == 0 || available > blocks {
		return Volume{}, errors.New("invalid or overflowing filesystem counts")
	}
	return Volume{TotalBytes: total, AvailableBytes: available * blockSize}, nil
}

func (s Store) Volume() (v Volume, err error) {
	dir, err := s.objects(false)
	if err != nil {
		return Volume{}, err
	}
	f, err := os.Open(dir)
	if errors.Is(err, os.ErrNotExist) {
		f, err = os.Open(s.Root)
	}
	if err != nil {
		return Volume{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	var stat syscall.Statfs_t
	if err := syscall.Fstatfs(int(f.Fd()), &stat); err != nil {
		return Volume{}, err
	}
	if stat.Bsize <= 0 {
		return Volume{}, errors.New("invalid filesystem block size")
	}
	v, err = volumeBytes(stat.Blocks, stat.Bavail, uint64(stat.Bsize))
	// ST_RDONLY on Linux and MNT_RDONLY on Darwin use the low bit.
	v.ReadOnly = stat.Flags&1 != 0
	return v, err
}

// ReadPins accepts a single controlled file, including a projected ConfigMap.
// A missing or concurrently replaced file must not clear existing protection.
func ReadPins(path string) (map[string]struct{}, error) {
	const limit = 1 << 20
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	before, err := f.Stat()
	if err != nil || !before.Mode().IsRegular() || before.Mode().Perm()&0022 != 0 || before.Size() > limit {
		return nil, errors.Join(errors.New("unsafe retention pin file"), err, f.Close())
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	after, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) || before.Mode() != after.Mode() || int64(len(data)) != before.Size() || before.Size() != after.Size() {
		return nil, errors.New("retention pin file changed while reading")
	}
	var input struct {
		Version string   `json:"version"`
		Hashes  []string `json:"hashes"`
	}
	if strictObject(data, &input) != nil || input.Version != "v1" || input.Hashes == nil || len(input.Hashes) > 10000 {
		return nil, errors.New("invalid retention pin file")
	}
	pins := make(map[string]struct{}, len(input.Hashes))
	for _, hash := range input.Hashes {
		if _, ok := pins[hash]; ok || !ValidHash(hash) {
			return nil, errors.New("invalid or duplicate retention pin")
		}
		pins[hash] = struct{}{}
	}
	return pins, nil
}

const maxInventoryEntries = 1_000_000

type Inventory struct {
	ProtectedBytes    uint64    `json:"protectedBytes"`
	ProtectedObjects  int       `json:"protectedObjects"`
	ExpiredObjects    int       `json:"expiredObjects"`
	OldestUnprotected time.Time `json:"oldestUnprotected,omitzero"`
}

// Inventory counts the logical file sizes of pinned objects. Retention scans
// validate manifests and file sizes without rereading entire section payloads.
func (s Store) Inventory(ctx context.Context, before time.Time, pins map[string]struct{}) (result Inventory, err error) {
	if err := ctx.Err(); err != nil {
		return Inventory{}, err
	}
	if pins == nil {
		return Inventory{}, errors.New("missing retention pin set")
	}
	for hash := range pins {
		if !ValidHash(hash) {
			return Inventory{}, errors.New("invalid protected artifact hash")
		}
	}
	dir, err := s.objects(false)
	if err != nil {
		return Inventory{}, err
	}
	f, err := os.Open(dir)
	if errors.Is(err, os.ErrNotExist) && len(pins) == 0 {
		return Inventory{}, nil
	}
	if err != nil {
		return Inventory{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	original, err := f.Stat()
	if err != nil {
		return Inventory{}, err
	}
	seen := 0
	for {
		batch, err := f.ReadDir(128)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return Inventory{}, err
		}
		seen += len(batch)
		if seen > maxInventoryEntries {
			return Inventory{}, errors.New("artifact inventory entry budget exceeded")
		}
		for _, entry := range batch {
			if err := ctx.Err(); err != nil {
				return Inventory{}, err
			}
			hash := entry.Name()
			if !ValidHash(hash) && !stagingPattern.MatchString(hash) {
				continue
			}
			if !entry.IsDir() {
				return Inventory{}, errors.New("invalid managed artifact directory")
			}
			info, err := entry.Info()
			if err != nil {
				return Inventory{}, err
			}
			if _, pinned := pins[hash]; !pinned {
				if result.OldestUnprotected.IsZero() || info.ModTime().Before(result.OldestUnprotected) {
					result.OldestUnprotected = info.ModTime().UTC()
				}
				if info.ModTime().Before(before) {
					result.ExpiredObjects++
				}
				continue
			}
			path := filepath.Join(dir, hash)
			m, err := loadManifest(path, DefaultLimits(), true)
			if err != nil {
				return Inventory{}, err
			}
			if m.ContentHash != hash {
				return Inventory{}, errors.New("protected artifact content address mismatch")
			}
			stat, err := os.Lstat(filepath.Join(path, ManifestFile))
			if err != nil {
				return Inventory{}, err
			}
			if !stat.Mode().IsRegular() || stat.Size() <= 0 || stat.Size() > DefaultLimits().MaxManifestBytes {
				return Inventory{}, errors.New("invalid protected manifest size")
			}
			n := uint64(stat.Size())
			for _, section := range m.Sections {
				n += uint64(section.Bytes)
			}
			total, carry := bits.Add64(result.ProtectedBytes, n, 0)
			if carry != 0 {
				return Inventory{}, errors.New("protected size overflow")
			}
			result.ProtectedBytes = total
			result.ProtectedObjects++
		}
	}
	current, err := os.Lstat(dir)
	if err != nil {
		return Inventory{}, err
	}
	if !os.SameFile(original, current) || !original.ModTime().Equal(current.ModTime()) || result.ProtectedObjects != len(pins) {
		return Inventory{}, errors.New("artifact inventory changed or protected references missing")
	}
	return result, ctx.Err()
}
