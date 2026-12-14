package compatibility

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	gatewayv1 "github.com/3fsrf/3fs-reliability-fabric/api/gateway/v1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/gateway/server"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/admin"
)

type expectation struct {
	Release          string `json:"release"`
	Evidence         string `json:"evidence"`
	Format           string `json:"format"`
	ConfigVersion    string `json:"configVersion"`
	UnknownTargets   *int   `json:"unknownTargets"`
	NormalizedSHA256 string `json:"normalizedSHA256"`
}

func TestVersionMatrix(t *testing.T) {
	testReleases(t, "testdata", "synthetic")
	if dir, ok := os.LookupEnv("THREEFS_SANITIZED_MATRIX"); ok {
		if !filepath.IsAbs(dir) {
			t.Fatal("THREEFS_SANITIZED_MATRIX must be absolute")
		}
		testReleases(t, dir, "sanitized")
	}
}

func testReleases(t *testing.T, dir, evidence string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) == 0 {
		t.Fatal("missing or empty version matrix")
	}
	releasePattern := regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.+-]{0,127}$`)
	for _, entry := range entries {
		if !entry.IsDir() || !releasePattern.MatchString(entry.Name()) {
			t.Fatal("invalid release directory")
		}
		t.Run(evidence+"/"+entry.Name(), func(t *testing.T) {
			root, err := os.OpenRoot(filepath.Join(dir, entry.Name()))
			if err != nil {
				t.Fatal("cannot open release directory")
			}
			defer root.Close()
			file, err := root.Open("expected.json")
			if err != nil {
				t.Fatal("missing expected.json")
			}
			defer file.Close()
			info, err := file.Stat()
			if err != nil || !info.Mode().IsRegular() || info.Size() > 65536 {
				t.Fatal("invalid expected.json size or type")
			}
			var want expectation
			decoder := json.NewDecoder(io.LimitReader(file, 65537))
			decoder.DisallowUnknownFields()
			if decoder.Decode(&want) != nil || decoder.Decode(new(any)) != io.EOF || want.Release != entry.Name() || want.Evidence != evidence || want.Format != server.FormatVersion || want.UnknownTargets == nil || *want.UnknownTargets < 0 {
				t.Fatal("invalid release, evidence, format or expectation file")
			}
			p := admin.Provider{ClusterID: "matrix", Endpoints: []admin.Endpoint{{}}, Dial: func(context.Context, admin.Endpoint) (admin.Client, error) {
				return replay{root: root, want: want}, nil
			}}
			f, err := p.Collect(t.Context(), model.CollectInput{ClusterID: "matrix"})
			if err != nil || !f.Complete || len(f.Missing) != 0 || f.Capabilities.ConfigVersion != want.ConfigVersion || len(f.Nodes) == 0 || len(f.Targets) == 0 || len(f.Chains) == 0 || len(f.ChainTables) == 0 {
				t.Fatal("incomplete or inconsistent capture, check redacted files and expected configVersion")
			}
			for _, n := range f.Nodes {
				if n.Hostname != "" || len(n.Tags) > 0 {
					t.Fatal("raw placement identifiers exposed")
				}
			}
			unknown := 0
			for _, target := range f.Targets {
				if target.RawPublicState == "" || target.RawLocalState == "" {
					t.Fatal("lost raw target state")
				}
				if evidence == "synthetic" && want.Release == "e23f2af" && (target.DiskIndex == nil || *target.DiskIndex != 0) {
					t.Fatal("fixture disk index zero was dropped or changed")
				}
				if target.State == model.Unknown {
					unknown++
				}
			}
			if unknown != *want.UnknownTargets {
				t.Fatalf("unexpected unknown state count: %d", unknown)
			}
			s := model.ClusterSnapshot{APIVersion: model.SnapshotAPIVersion, ClusterID: "matrix", CreatedAt: f.ObservedAt, ObservedAt: f.ObservedAt, Capabilities: f.Capabilities, ConfigVersion: f.Capabilities.ConfigVersion, Nodes: f.Nodes, Targets: f.Targets, Chains: f.Chains, ChainTables: f.ChainTables}
			if s.Validate() != nil {
				t.Fatal("invalid snapshot references or state")
			}
			digest, err := normalizedHash(f)
			if err != nil {
				t.Fatal(err)
			}
			if digest != want.NormalizedSHA256 {
				t.Fatalf("normalizedSHA256 mismatch, observed %s", digest)
			}
			t.Logf("nodes=%d targets=%d chains=%d tableVersions=%d normalizedSHA256=%s", len(f.Nodes), len(f.Targets), len(f.Chains), len(f.ChainTables), digest)
		})
	}
}

type replay struct {
	root *os.Root
	want expectation
}

func (r replay) Close() error { return nil }
func (r replay) Capabilities(context.Context, string) (*gatewayv1.CapabilitiesResponse, error) {
	return &gatewayv1.CapabilitiesResponse{Release: r.want.Release, ChainVersionCapture: true}, nil
}
func (r replay) Stream(_ context.Context, name string, q *gatewayv1.QueryRequest) (io.ReadCloser, error) {
	if q.FormatVersion != r.want.Format {
		return nil, errors.New("wrong format")
	}
	if q.Table != nil {
		name = fmt.Sprintf("%s-%s-%s", name, q.Table.TableId, q.Table.Version)
	}
	file, err := r.root.Open(name + ".txt")
	if err != nil {
		return nil, err
	}
	stat, err := file.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() > 2<<30 {
		file.Close()
		return nil, errors.New("invalid fixture file")
	}
	return file, nil
}

// Only wall-clock collection times vary when replaying the same files.
func normalizedHash(f model.Fragment) (string, error) {
	var zero time.Time
	f.ObservedAt = zero
	for i := range f.Nodes {
		f.Nodes[i].Quality.ObservedAt = zero
	}
	for i := range f.Targets {
		f.Targets[i].Quality.ObservedAt = zero
	}
	for i := range f.Chains {
		f.Chains[i].Quality.ObservedAt = zero
	}
	for i := range f.ChainTables {
		f.ChainTables[i].Quality.ObservedAt = zero
	}
	for i := range f.Paths {
		f.Paths[i].ObservedAt = zero
		f.Paths[i].Quality.ObservedAt = zero
	}
	return model.CanonicalHash(f)
}
