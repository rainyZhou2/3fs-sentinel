package collector

import (
	"context"
	"crypto/sha256"
	"fmt"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func probeFixture(t *testing.T) probeConfig {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	payload := "reserved-read-probe"
	write(t, dir, "canary", payload)
	return probeConfig{File: dir + "/canary", Size: len(payload) + 1, Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(payload+"\n"))), Mode: "buffered", TimeoutMS: 500}
}

func TestProbeFile(t *testing.T) {
	cfg := probeFixture(t)
	if err := cfg.validate(time.Second); err != nil {
		t.Fatal(err)
	}
	test := func(c probeConfig, want bool) {
		t.Helper()
		p := fileProbe{cfg: c, read: c.verify}
		result, err := p.run(t.Context())
		if err == nil != want || result.Healthy == nil || *result.Healthy != want || result.Observed.IsZero() || result.Mode != c.Mode {
			t.Fatal(result, err)
		}
	}
	test(cfg, true)
	for _, mutate := range []func(*probeConfig){
		func(c *probeConfig) { c.Size++ },
		func(c *probeConfig) { c.Digest = strings.Repeat("0", 64) },
		func(c *probeConfig) { c.File += "-missing" },
		func(c *probeConfig) {
			if err := os.Symlink(c.File, c.File+"-link"); err != nil {
				t.Fatal(err)
			}
			c.File += "-link"
		},
		func(c *probeConfig) {
			if err := os.Symlink(filepath.Dir(c.File), c.File+"-dir"); err != nil {
				t.Fatal(err)
			}
			c.File += "-dir/canary"
		},
	} {
		bad := cfg
		mutate(&bad)
		test(bad, false)
	}
	if err := os.Chmod(cfg.File, 0666); err != nil {
		t.Fatal(err)
	}
	test(cfg, false)
	for _, mutate := range []func(*probeConfig){
		func(c *probeConfig) { c.Mode = "direct"; c.Size = 17 },
		func(c *probeConfig) { c.Mode = "auto" },
		func(c *probeConfig) { c.Digest = "" },
		func(c *probeConfig) { c.File = "relative" },
		func(c *probeConfig) { c.TimeoutMS = 1500 },
		func(c *probeConfig) { c.Size = 1<<20 + 1 },
	} {
		bad := cfg
		mutate(&bad)
		if bad.validate(time.Second) == nil {
			t.Fatal("invalid probe", bad)
		}
	}
}

func TestProbeTimeoutIsBounded(t *testing.T) {
	release := make(chan struct{})
	done := make(chan struct{})
	var calls atomic.Int32
	probe := fileProbe{cfg: probeConfig{Mode: "buffered", TimeoutMS: 20}, read: func() error { calls.Add(1); <-release; close(done); return nil }}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for range 10 {
		r, err := probe.run(ctx)
		if err == nil || *r.Healthy {
			t.Fatal("late read reported healthy")
		}
	}
	close(release)
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("blocked probe did not exit")
	}
	if calls.Load() != 1 {
		t.Fatal("unbounded reads", calls.Load())
	}
}

func TestProbeCannotBeOverridden(t *testing.T) {
	root, n := sysFixture(t)
	node, err := (&sampler{root: root, node: n, cluster: "lab"}).read(t.Context(), observed)
	if err != nil {
		t.Fatal(err)
	}
	var history progressHistory
	healthy := true
	feed := strings.Replace(progress, `"version":"v1"`, `"version":"v1","dataPathHealthy":true`, 1)
	for _, ok := range []bool{true, false, true} {
		healthy = ok
		p := telemetry.ReadProbe{Healthy: &healthy, Mode: "buffered", Observed: observed}
		input := observations{file: []byte(feed), probe: &p}
		out, err := history.combine("lab", adminData(), []nodeReport{node}, input, observed, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		var v telemetry.Report
		if err := decode(out.data, &v); err != nil {
			t.Fatal(err)
		}
		if v.DataPathHealthy == nil || *v.DataPathHealthy != ok || v.ReadProbe == nil || v.Devices[0].NodeID != "1" || v.Devices[1].NodeID != "1" {
			t.Fatal(string(out.data))
		}
		_, fragment, err := v.Encode(observed)
		if err != nil || fragment.Paths[1].Quality.RawReference != v.TopologyFingerprint {
			t.Fatal(err, fragment.Paths)
		}
	}
}

func TestProbeStrength(t *testing.T) {
	root, n := sysFixture(t)
	node, err := (&sampler{root: root, node: n, cluster: "lab"}).read(t.Context(), observed)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"buffered", "direct"} {
		ok := true
		out, err := new(progressHistory).combine("lab", adminData(), []nodeReport{node}, observations{probe: &telemetry.ReadProbe{Healthy: &ok, Mode: mode, Observed: observed}}, observed, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		var report telemetry.Report
		if err := decode(out.data, &report); err != nil {
			t.Fatal(err)
		}
		if mode == "buffered" && report.DataPathHealthy != nil || mode == "direct" && (report.DataPathHealthy == nil || !*report.DataPathHealthy) {
			t.Fatalf("wrong data path evidence for %s", mode)
		}
	}
}
