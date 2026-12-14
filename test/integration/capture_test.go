//go:build integration

package integration

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/cli"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"io"
	"path/filepath"
	"testing"
)

func TestDirectCapture(t *testing.T) {
	dir := t.TempDir()
	addr, _ := gateway(t, dir)
	root := cli.NewRootCommand()
	root.SetOut(io.Discard)
	dest := filepath.Join(dir, "capture")
	root.SetArgs([]string{"snapshot", "capture", "--cluster", "lab", "--gateway", addr, "--ca", dir + "/ca.crt", "--cert", dir + "/tls.crt", "--key", dir + "/tls.key", "-o", dest})
	checked(t, root.ExecuteContext(t.Context()))
	s, m, err := artifact.ReadSnapshot(dest, artifact.DefaultLimits())
	checked(t, err)
	if !m.Complete || s.ClusterID != "lab" || len(s.Chains) != 1 || len(s.Targets) != 2 {
		t.Fatal(m)
	}
}
