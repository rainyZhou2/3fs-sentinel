package cli

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/lab"
	"github.com/spf13/cobra"
)

func verifyLabCommand(policy *string) *cobra.Command {
	var req lab.Requirements
	var input, server, cluster, token string
	cmd := &cobra.Command{Use: "verify", Short: "Verify Gateway, device, path, position counter and recovery evidence", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) (result error) {
		if !labelValid(req.Release) || server != "" && !labelValid(cluster) {
			return exit(2, fmt.Errorf("invalid release or cluster"))
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 3*time.Minute)
		defer cancel()
		dir := input
		if server != "" {
			tmp, err := os.MkdirTemp("", "3fsrf-lab-")
			if err != nil {
				return exit(3, err)
			}
			defer func() {
				if err := os.RemoveAll(tmp); err != nil {
					result = errors.Join(result, err)
				}
			}()
			dir = filepath.Join(tmp, "capture")
			if err := downloadArchive(ctx, server, token, "/snapshot/export?cluster="+url.QueryEscape(cluster), tmp, maxExportBytes, func(path string) error { return exit(3, publishExport(path, dir, cluster)) }); err != nil {
				return err
			}
		}
		_, m, p, g, err := loadGraph(dir, *policy)
		if err != nil {
			return err
		}
		report, err := lab.Inspect(ctx, g, p, m.ContentHash, req, time.Now().UTC())
		if err != nil {
			return exit(4, err)
		}
		if server != "" {
			report.Online = true
			current, err := currentCapture(ctx, server, token, cluster, m.ContentHash, m.ConfigVersion, report.PolicyHash, true)
			if err != nil {
				return err
			}
			if !current {
				report.Block("LatestCaptureChanged")
			}
		}
		if !time.Now().Before(report.ValidUntil) {
			report.Block("StaleObservation")
		}
		if err := printJSON(cmd, report); err != nil {
			return err
		}
		if !report.Passed {
			return exit(10, fmt.Errorf("incomplete or inconsistent lab evidence"))
		}
		return nil
	}}
	f := cmd.Flags()
	f.StringVar(&req.Release, "release", "", "expected 3FS release")
	f.BoolVar(&req.RequireRecovery, "require-recovery", false, "require an active measured recovery")
	f.BoolVar(&req.AllowBuffered, "allow-buffered-probe", false, "accept buffered probe reads for local testing")
	f.StringVar(&input, "input", "", "recent snapshot directory")
	f.StringVar(&server, "server", "", "controller HTTPS endpoint")
	f.StringVar(&cluster, "cluster", "", "3FS cluster ID")
	f.StringVar(&token, "token-file", "", "protected API token file")
	_ = cmd.MarkFlagRequired("release")
	cmd.MarkFlagsOneRequired("input", "server")
	cmd.MarkFlagsMutuallyExclusive("input", "server")
	cmd.MarkFlagsMutuallyExclusive("server", "allow-buffered-probe")
	cmd.MarkFlagsRequiredTogether("server", "cluster", "token-file")
	return cmd
}
