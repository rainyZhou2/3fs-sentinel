package artifact

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type cancelDecode struct {
	context.Context
	remaining int
	cancel    context.CancelFunc
}

func (c *cancelDecode) Err() error {
	c.remaining--
	if c.remaining == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

func TestReadSnapshotAt(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "snapshot")
	s := fixture()
	for i := range 2048 {
		s.Nodes = append(s.Nodes, model.ServiceNode{ID: fmt.Sprintf("n-%d", i)})
	}
	m, err := WriteSnapshot(dir, s)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	interrupted := &cancelDecode{Context: ctx, cancel: cancel, remaining: 64}
	got, _, err := ReadSnapshotAt(interrupted, dir, m.ContentHash, DefaultLimits())
	if !errors.Is(err, context.Canceled) || got != nil {
		t.Fatalf("decode ignored cancellation: %v", err)
	}
	for _, hash := range []string{"", "sha256:" + strings.Repeat("f", 64)} {
		if got, _, err := ReadSnapshotAt(t.Context(), dir, hash, DefaultLimits()); got != nil || err == nil {
			t.Fatal("accepted unpinned bytes", hash)
		}
	}
	got, loaded, err := ReadSnapshotAt(t.Context(), dir, m.ContentHash, DefaultLimits())
	if err != nil || loaded.ContentHash != m.ContentHash || len(got.Nodes) != len(s.Nodes) {
		t.Fatal(err, loaded)
	}
}
