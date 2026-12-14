package artifact

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type SnapshotEntry struct {
	Hash          string    `json:"hash"`
	CreatedAt     time.Time `json:"createdAt"`
	ConfigVersion string    `json:"configVersion"`
	Complete      bool      `json:"complete"`
}
type SnapshotPage struct {
	Items []SnapshotEntry `json:"items"`
	Next  string          `json:"next,omitempty"`
}

// The catalogue indexes retained manifests only. Opening a result still
// authenticates the workspace and checks all section digests. A collection
// can race retention, so a cursor orders observations without pinning them.
func (s Store) Snapshots(ctx context.Context, cluster string, until time.Time, cursor string, limit int) (page SnapshotPage, err error) {
	if cluster == "" || limit < 1 || limit > 100 || cursor != "" && (until.IsZero() || !ValidHash(cursor)) {
		return page, fmt.Errorf("invalid catalogue request")
	}
	dir, err := s.objects(false)
	if err != nil {
		return page, err
	}
	entries, err := os.Open(dir)
	if err != nil {
		return page, err
	}
	defer func() { err = errors.Join(err, entries.Close()) }()
	page.Items = make([]SnapshotEntry, 0, limit+2)
	limits := DefaultLimits()
	limits.MaxManifestBytes = 64 << 10
	left := 16384
	for {
		batch, err := entries.ReadDir(128)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return page, err
		}
		left -= len(batch)
		if left < 0 {
			return SnapshotPage{}, fmt.Errorf("catalogue scan budget exceeded")
		}
		for _, e := range batch {
			if err := ctx.Err(); err != nil {
				return SnapshotPage{}, err
			}
			if !ValidHash(e.Name()) || !e.IsDir() {
				continue
			}
			m, err := loadManifest(filepath.Join(dir, e.Name()), limits, true)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil || m.ContentHash != e.Name() {
				return SnapshotPage{}, fmt.Errorf("unverified catalogue entry")
			}
			if m.APIVersion != model.SnapshotAPIVersion || m.ClusterID != cluster {
				continue
			}
			if !until.IsZero() && (m.CreatedAt.After(until) || m.CreatedAt.Equal(until) && m.ContentHash <= cursor) {
				continue
			}
			item := SnapshotEntry{m.ContentHash, m.CreatedAt, m.ConfigVersion, m.Complete}
			i, _ := slices.BinarySearchFunc(page.Items, item, func(a, b SnapshotEntry) int {
				return cmp.Or(b.CreatedAt.Compare(a.CreatedAt), cmp.Compare(a.Hash, b.Hash))
			})
			if i <= limit {
				page.Items = slices.Insert(page.Items, i, item)
				page.Items = page.Items[:min(len(page.Items), limit+1)]
			}
		}
	}
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		last := page.Items[limit-1]
		page.Next = last.CreatedAt.UTC().Format(time.RFC3339Nano) + "," + last.Hash
	}
	return page, ctx.Err()
}
