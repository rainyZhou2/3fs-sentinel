package httpserver

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func TestScheduledReview(t *testing.T) {
	c, hash := testConsole(t, 0)
	c.Namespace = "lab"
	c.ViewerTokenHash = sha256.Sum256([]byte("viewer"))
	c.ReadCluster = "east"
	ph, err := model.CanonicalHash(model.DefaultPolicy("east"))
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/schedule?cluster=east&hash=" + hash + "&policyHash=" + ph + "&id=first&maxBatch=1"
	h := New(c).Handler()
	consoleGet(t, h, path, "viewer", 403)
	w := consoleGet(t, h, path, "unit", 200)
	if !strings.Contains(w.Body.String(), `"blocked":[`) {
		t.Fatal(w.Body.String())
	}
	var res struct {
		Data struct {
			Hash string `json:"scheduleHash"`
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil || !artifact.ValidHash(res.Data.Hash) {
		t.Fatal(err)
	}
	consoleGet(t, h, path+"&batch=1&scheduleHash="+res.Data.Hash, "unit", 422)
	for _, arg := range []string{"&batch=2", "&maxBatch=1", "&offset=0", "&limit=1", "&secondary=first", "&q=bad", "&scheduleHash=" + hash, "&batch=0&scheduleHash=" + hash} {
		consoleGet(t, h, path+arg, "unit", 400)
	}
	consoleGet(t, h, strings.Replace(path, "maxBatch=1", "maxBatch=9", 1), "unit", 400)
	consoleGet(t, h, strings.Replace(path, "id=first", "id=a,b,c,d,e,f,g,h,i", 1), "unit", 400)
	calls := 0
	c.LatestSnapshot = func(context.Context, string) (CaptureStatus, error) {
		calls++
		if calls > 1 {
			hash = ph
		}
		return CaptureStatus{Hash: hash, Complete: true, ConfigVersion: "2"}, nil
	}
	consoleGet(t, New(c).Handler(), path, "unit", 409)
}

func TestSnapshotCatalogue(t *testing.T) {
	c, hash := testConsole(t, 0)
	c.ReadCluster = "east"
	c.ViewerTokenHash = sha256.Sum256([]byte("viewer"))
	c.SummaryTokenHash = sha256.Sum256([]byte("summary"))
	snap, _, err := c.Store.GetSnapshot(hash, artifact.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	snap.Nodes[0].Hostname = "other"
	m, err := c.Store.PutSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	snap.ClusterID = "west"
	foreign, err := c.Store.PutSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/snapshots?cluster=east&hash=" + hash + "&limit=1"
	h := New(c).Handler()
	consoleGet(t, h, path, "summary", 403)
	consoleGet(t, h, strings.Replace(path, "east", "west", 1), "viewer", 403)
	consoleGet(t, h, path+"&cursor="+hash, "viewer", 400)
	consoleGet(t, h, path+"&until=invalid", "viewer", 400)
	before := consoleGet(t, h, path+"&until=2000-01-01T00:00:00Z", "viewer", 200)
	if !strings.Contains(before.Body.String(), `"items":[]`) {
		t.Fatal(before.Body.String())
	}
	var result struct {
		Data struct {
			Items []struct {
				Hash string `json:"hash"`
			} `json:"items"`
			Next string `json:"next"`
		}
	}
	seen := map[string]bool{}
	for i := range 2 {
		w := consoleGet(t, h, path, "viewer", 200)
		result.Data.Next = ""
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || len(result.Data.Items) != 1 || strings.Contains(w.Body.String(), foreign.ContentHash) || (i == 0) != (result.Data.Next != "") {
			t.Fatal(w.Body.String(), err)
		}
		seen[result.Data.Items[0].Hash] = true
		path += "&cursor=" + result.Data.Next
	}
	if !seen[hash] || !seen[m.ContentHash] {
		t.Fatal(seen)
	}
}
