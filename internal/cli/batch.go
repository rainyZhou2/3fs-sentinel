package cli

import (
	"context"

	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/3fsrf/3fs-reliability-fabric/internal/simulator"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
		in, err := maintenance.Baseline(s, m.ContentHash, p, time.Now())
		if err != nil || schedule.SnapshotHash != in.SnapshotHash || schedule.PolicyHash != in.PolicyHash || schedule.SimulatorVersion != in.SimulatorVersion || len(validation.IsDNS1123Subdomain(p.Name)) > 0 || len(validation.IsDNS1123Subdomain(p.ClusterRef)) > 0 {
			return exit(4, fmt.Errorf("stale or mismatched baseline or policy"))
		}
		b := schedule.Batches[index-1]
		if b.MaintenanceAssessment == nil || len(b.Nodes) != len(b.Actions) {
			return exit(4, fmt.Errorf("missing assessment or inconsistent actions"))
		}
		for i, a := range b.Actions {
			if a.Validate() != nil || a.Type != model.EvaluateMaintenance || a.ResourceID != b.Nodes[i] {
				return exit(4, fmt.Errorf("inconsistent batch actions"))
			}
		}
		action := model.Action{Type: model.EvaluateMaintenanceBatch, NodeIDs: b.Nodes}
		if b.Secondary != nil {
			action.SecondaryNodeID = b.Secondary.Node
		}
		in.Actions = []model.Action{action}
		ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
		defer cancel()
		a, err := (simulator.Simulator{}).Simulate(ctx, s, in)
		if err != nil || !a.FeasibleByModel || a.Maintenance == nil || a.Maintenance.PrimaryHash != b.SimulationHash || !slices.Equal(a.Maintenance.Nodes, b.Nodes) || !time.Now().Before(planner.ValidUntil(s, p)) {
			return exit(4, fmt.Errorf("batch is stale, blocked or differs from the scheduled simulation"))
		}
		if b.Secondary != nil && (!b.Secondary.Feasible || a.Maintenance.Secondary == nil || b.Secondary.Hash != a.Maintenance.Secondary.Hash) {
			return exit(4, fmt.Errorf("secondary forecast differs from schedule"))
		}
		plan := v1alpha1.StorageMaintenancePlan{
			TypeMeta:   metav1.TypeMeta{Kind: "StorageMaintenancePlan", APIVersion: v1alpha1.GroupVersion.String()},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1alpha1.MaintenancePlanSpec{ClusterRef: p.ClusterRef, PolicyRef: p.Name,
				Action:   v1alpha1.PlanAction{Type: string(action.Type), NodeIDs: b.Nodes, SecondaryNodeID: action.SecondaryNodeID},
				Snapshot: v1alpha1.SnapshotReference{Hash: m.ContentHash, ObservedAt: metav1.NewTime(s.ObservedAt.Truncate(time.Second)), ConfigVersion: s.ConfigVersion},
				Approval: v1alpha1.ApprovalSpec{Required: true}},
		}
		return printJSON(cmd, map[string]any{"apiVersion": plan.APIVersion, "kind": plan.Kind, "metadata": plan.ObjectMeta, "spec": plan.Spec})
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
