package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planfile"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/util/validation"
	strict "sigs.k8s.io/json"
)

func batchCommand() *cobra.Command {
	var input, policyFile, file, name, ns string
	var index int
	cmd := &cobra.Command{Use: "batch", Short: "Recheck one scheduled batch and print an unapproved maintenance CR", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		if index < 1 || index > 64 || len(validation.IsDNS1123Subdomain(name)) != 0 || len(validation.IsDNS1123Label(ns)) != 0 {
			return exit(2, fmt.Errorf("invalid batch number, plan name or namespace"))
		}
		raw, err := readInput(file, 32<<20, false)
		if err != nil {
			return exit(2, err)
		}
		var schedule maintenance.Schedule
		if issues, err := strict.UnmarshalStrict(raw, &schedule); err != nil || len(issues) > 0 || index > len(schedule.Batches) || len(schedule.Batches) > 64 {
			return exit(2, fmt.Errorf("invalid schedule or missing batch"))
		}
		expected := schedule.ScheduleHash
		schedule.ScheduleHash = ""
		actual, err := model.CanonicalHash(schedule)
		if err != nil || actual != expected {
			return exit(4, fmt.Errorf("schedule digest mismatch"))
		}
		s, m, p, err := loadSnapshot(input, policyFile)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
		defer cancel()
		draft, err := planfile.Draft(ctx, s, m.ContentHash, p, schedule, index, name, ns)
		if err != nil {
			return exit(4, err)
		}
		return printJSON(cmd, draft)
	}}
	f := cmd.Flags()
	f.StringVar(&input, "input", "", "fresh snapshot")
	f.StringVar(&policyFile, "policy", "", "observed policy file")
	f.StringVar(&file, "schedule", "", "saved schedule JSON")
	f.StringVar(&name, "name", "", "new plan name")
	f.StringVar(&ns, "namespace", "default", "plan namespace")
	f.IntVar(&index, "batch", 0, "one-based index in batches")
	for _, k := range []string{"input", "schedule", "name", "batch"} {
		_ = cmd.MarkFlagRequired(k)
	}
	return cmd
}

func reviewRejoinCommand() *cobra.Command {
	var server, token, uid, hash, archive, change string
	cmd := &cobra.Command{Use: "review-rejoin <name>", Short: "Check the latest evidence for a previously approved batch", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		if (archive == "" && change != "") || (archive != "" && !labelValid(change)) || len(validation.IsDNS1123Subdomain(args[0])) != 0 || !artifact.ValidHash(hash) || uid == "" || len(uid) > 128 {
			return exit(2, fmt.Errorf("invalid plan identity"))
		}
		q := url.Values{"uid": {uid}, "hash": {hash}}
		resp, err := controllerGET(cmd.Context(), server, token, "/api/v1/plans/"+url.PathEscape(args[0])+"/rejoin?"+q.Encode())
		if err != nil {
			return err
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
		err = errors.Join(err, resp.Body.Close())
		if err != nil {
			return exit(5, err)
		}
		var response struct {
			maintenance.Verification
			Verdict *bool `json:"rejoined"`
		}
		checked := time.Now().UTC()
		issues, decodeErr := strict.UnmarshalStrict(data, &response, strict.DisallowDuplicateFields)
		v := response.Verification
		if response.Verdict != nil {
			v.Rejoined = *response.Verdict
		}
		if resp.StatusCode != 200 || len(data) > 1<<20 || response.Verdict == nil || decodeErr != nil || len(issues) > 0 || v.PlanUID != uid || v.AnalysisHash != hash || !validReview(v, checked) {
			return exit(4, fmt.Errorf("approved batch or fresh, consistent observation unavailable (HTTP %d)", resp.StatusCode))
		}
		if archive != "" {
			if err := storeReview(archive, rejoinRecord{"3fsrf-rejoin/v1", args[0], change, checked, v}); err != nil {
				return exit(5, fmt.Errorf("archive rejoin: %w", err))
			}
		}
		if !time.Now().Before(v.ValidUntil) {
			return exit(4, fmt.Errorf("rejoin expired during review"))
		}
		if err := printJSON(cmd, v); err != nil {
			return err
		}
		if !v.Rejoined || len(v.Reasons) != 0 {
			return exit(10, fmt.Errorf("rejoin not confirmed"))
		}
		return nil
	}}
	f := cmd.Flags()
	f.StringVar(&archive, "archive", "", "new private file to preserve the review")
	f.StringVar(&change, "change-ref", "", "external ticket reference, without sensitive data")
	cmd.MarkFlagsRequiredTogether("archive", "change-ref")
	f.StringVar(&server, "server", "", "controller endpoint")
	f.StringVar(&token, "token-file", "", "protected API token file")
	f.StringVar(&uid, "uid", "", "approved plan UID")
	f.StringVar(&hash, "analysis-hash", "", "approved analysis artifact hash")
	for _, k := range []string{"server", "token-file", "uid", "analysis-hash"} {
		_ = cmd.MarkFlagRequired(k)
	}
	return cmd
}
