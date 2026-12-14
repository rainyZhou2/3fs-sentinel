package httpserver

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/history"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestTrendsBoundToScopeAndTime(t *testing.T) {
	cfg, hash := testConsole(t, 0)
	earlier, _, err := cfg.Store.GetSnapshot(hash, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	earlier.ObservedAt = earlier.ObservedAt.Add(-time.Second)
	old, err := cfg.Store.PutSnapshot(earlier)
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/trends?cluster=east&hash="
	h := New(cfg).Handler()
	w := consoleGet(t, h, path+hash+"&before="+old.ContentHash+"&limit=1", "unit", 200)
	var out struct {
		Data history.Report `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || len(out.Data.Frames) != 2 || !out.Data.Recomputed || out.Data.Frames[0].SnapshotHash != old.ContentHash || out.Data.Frames[1].SnapshotHash != hash || out.Data.Frames[1].Delta != nil {
		t.Fatalf("unexpected frame %v %s", err, w.Body.String())
	}
	consoleGet(t, h, path+old.ContentHash+"&before="+hash, "unit", 422)
	for _, q := range []string{"&before=" + hash, "&before=bad", "&affectedOnly=true", "&q=any", "&offset=2000001"} {
		consoleGet(t, h, path+hash+q, "unit", 400)
	}
	earlier.ClusterID = "west"
	other, err := cfg.Store.PutSnapshot(earlier)
	if err != nil {
		t.Fatal(err)
	}
	consoleGet(t, h, path+hash+"&before="+other.ContentHash, "unit", 422)
	reads := 0
	cfg.LatestSnapshot = func(ctx context.Context, cluster string) (CaptureStatus, error) {
		reads++
		p := model.DefaultPolicy(cluster)
		if reads == 2 {
			p.Name = "replacement"
		}
		return CaptureStatus{Hash: hash, Policy: &p, ConfigVersion: "2"}, nil
	}
	consoleGet(t, New(cfg).Handler(), path+hash, "unit", 409)
}
