package cli

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/provider"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/admin"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/aiworkload"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/hardware"
	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
)

func directCapture() *cobra.Command {
	var cluster, output, topology, workloads string
	var endpoint admin.Endpoint
	var timeout time.Duration
	c := &cobra.Command{Use: "capture", Short: "Capture an immutable snapshot directly from a read-only mTLS gateway", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		host, port, err := net.SplitHostPort(endpoint.Address)
		n, parseErr := strconv.ParseUint(port, 10, 16)
		if err != nil || parseErr != nil || n == 0 || host == "" || strings.TrimSpace(cluster) == "" || len(cluster) > 253 || strings.TrimSpace(output) == "" || timeout < time.Second || timeout > 5*time.Minute {
			return exit(2, fmt.Errorf("invalid gateway, cluster, output or capture timeout"))
		}
		if _, err := os.Lstat(output); !os.IsNotExist(err) {
			return exit(2, fmt.Errorf("destination exists or is inaccessible"))
		}
		if _, err := readInput(endpoint.KeyFile, 1<<20, true); err != nil {
			return exit(2, err)
		}
		sources := []provider.Provider{admin.Provider{ClusterID: cluster, Endpoints: []admin.Endpoint{endpoint}}}
		if topology != "" {
			data, err := readInput(topology, 16<<20, false)
			if err != nil {
				return exit(2, err)
			}
			p, err := hardware.Parse(data)
			if err != nil {
				return exit(2, err)
			}
			sources = append(sources, p)
		}
		if workloads != "" {
			data, err := readInput(workloads, 16<<20, false)
			if err != nil {
				return exit(2, err)
			}
			p, err := aiworkload.Parse(data)
			if err != nil {
				return exit(2, err)
			}
			sources = append(sources, p)
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
		defer cancel()
		s, err := (snapshot.Builder{Providers: sources, Timeout: timeout}).Build(ctx, cluster)
		if err != nil {
			return exit(5, err)
		}
		m, err := artifact.WriteSnapshot(output, s)
		if err != nil {
			return exit(3, err)
		}
		if err := printJSON(cmd, m); err != nil {
			return err
		}
		if !m.Complete {
			return exit(10, fmt.Errorf("snapshot published for observation only"))
		}
		return nil
	}}
	f := c.Flags()
	f.StringVar(&cluster, "cluster", "", "expected cluster ID")
	f.StringVar(&endpoint.Address, "gateway", "", "gateway host:port")
	f.StringVar(&endpoint.CAFile, "ca", "", "trusted gateway CA file")
	f.StringVar(&endpoint.CertFile, "cert", "", "client certificate file")
	f.StringVar(&endpoint.KeyFile, "key", "", "private key with owner-only permissions")
	f.StringVar(&endpoint.ServerName, "server-name", "", "expected gateway TLS name")
	f.StringVarP(&output, "output", "o", "", "new artifact directory")
	f.DurationVar(&timeout, "timeout", time.Minute, "total collection deadline")
	f.StringVar(&topology, "topology", "", "timestamped topology JSON")
	f.StringVar(&workloads, "workloads", "", "workload records JSON array")
	for _, name := range []string{"cluster", "gateway", "ca", "cert", "key", "output"} {
		_ = c.MarkFlagRequired(name)
	}
	return c
}
