package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/util/validation"
	strict "sigs.k8s.io/json"
)

type rejoinRecord struct {
	Version   string                   `json:"version"`
	Plan      string                   `json:"plan"`
	ChangeRef string                   `json:"changeRef"`
	CheckedAt time.Time                `json:"checkedAt"`
	Result    maintenance.Verification `json:"result"`
}

func validReview(v maintenance.Verification, at time.Time) bool {
	if !labelValid(v.PlanUID) || !artifact.ValidHash(v.AnalysisHash) || !artifact.ValidHash(v.After) || !artifact.ValidHash(v.Before) || v.Before == v.After || !artifact.ValidHash(v.PolicyHash) || !at.Before(v.ValidUntil) {
		return false
	}
	if !v.BeforeObservedAt.IsZero() || !v.AfterObservedAt.IsZero() {
		if v.BeforeObservedAt.IsZero() || !v.AfterObservedAt.After(v.BeforeObservedAt) || v.AfterObservedAt.After(at) {
			return false
		}
	}
	action := model.Action{Type: model.EvaluateMaintenanceBatch, NodeIDs: v.Nodes}
	if action.Validate() != nil {
		return false
	}
	seen := map[string]bool{}
	blocked := len(v.Reasons) > 0
	for _, c := range v.Checks {
		if !labelValid(c.Dimension) || seen[c.Dimension] {
			return false
		}
		seen[c.Dimension] = true
		switch c.Status {
		case "Pass":
			if len(c.Reasons) != 0 {
				return false
			}
		case "NotApplicable":
			if len(c.Reasons) != 0 || c.Dimension != "AffectedChains" && c.Dimension != "Recovery" {
				return false
			}
		case "Blocked", "Unknown":
			blocked = true
		default:
			return false
		}
	}
	for _, required := range []string{"Snapshot", "Topology", "ManagementPath", "MetadataPath", "DataPath", "ObservabilityPath", "Traffic", "AffectedChains", "Recovery"} {
		if !seen[required] {
			return false
		}
	}
	return v.Rejoined == !blocked
}

// Link creates a new name atomically without replacing a concurrent archive.
func storeReview(path string, r rejoinRecord) (err error) {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".rejoin-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.Remove(f.Name())) }()
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if !time.Now().Before(r.Result.ValidUntil) {
		return fmt.Errorf("rejoin expired before archive")
	}
	if err = os.Link(f.Name(), path); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(parent.Sync(), parent.Close())
}

func inspectRejoinCommand() *cobra.Command {
	var input, digest, before, after, policy string
	c := &cobra.Command{Use: "inspect-rejoin", Short: "Verify a pinned historical rejoin record and optionally replay its observations", Args: cobra.NoArgs, RunE: func(c *cobra.Command, _ []string) error {
		if !artifact.ValidHash(digest) || policy != "" && before == "" {
			return exit(2, fmt.Errorf("expected archive digest and paired replay inputs"))
		}
		data, err := readInput(input, 2<<20, true)
		if err != nil {
			return exit(3, err)
		}
		var r rejoinRecord
		issues, err := strict.UnmarshalStrict(data, &r)
		if digest != fmt.Sprintf("sha256:%x", sha256.Sum256(data)) || err != nil || len(issues) != 0 || r.Version != "3fsrf-rejoin/v1" || len(validation.IsDNS1123Subdomain(r.Plan)) != 0 || !labelValid(r.ChangeRef) || r.CheckedAt.IsZero() || r.CheckedAt.After(time.Now()) || !validReview(r.Result, r.CheckedAt) {
			return exit(3, fmt.Errorf("invalid rejoin archive or digest"))
		}
		if before != "" {
			s, m, p, g, err := loadGraph(before, policy)
			if err != nil {
				return err
			}
			_, n, _, post, err := loadGraph(after, "")
			if err != nil {
				return err
			}
			in, err := maintenance.Baseline(s, m.ContentHash, p, s.CreatedAt)
			v := r.Result
			if err != nil || v.Before != m.ContentHash || v.After != n.ContentHash || v.PolicyHash != in.PolicyHash {
				return exit(4, fmt.Errorf("archive inputs changed"))
			}
			ctx, cancel := context.WithTimeout(c.Context(), 2*time.Minute)
			defer cancel()
			got, err := maintenance.Verify(ctx, g, post, in, n.ContentHash, v.Nodes, r.CheckedAt)
			sameObservations := v.AfterObservedAt.IsZero() || got.BeforeObservedAt.Equal(v.BeforeObservedAt) && got.AfterObservedAt.Equal(v.AfterObservedAt)
			if err != nil || !sameObservations || got.Rejoined != v.Rejoined || got.ValidUntil.Before(v.ValidUntil) || !reflect.DeepEqual(got.Checks, v.Checks) || !reflect.DeepEqual(got.Reasons, v.Reasons) {
				return exit(4, fmt.Errorf("historical replay differs from recorded assessment"))
			}
		}
		return printJSON(c, map[string]any{"historical": true, "replayed": before != "", "record": r})
	}}
	f := c.Flags()
	f.StringVar(&input, "input", "", "owner-only review archive")
	f.StringVar(&digest, "digest", "", "independently retained archive SHA-256")
	f.StringVar(&before, "before", "", "approved baseline snapshot directory")
	f.StringVar(&after, "after", "", "post-maintenance snapshot directory")
	f.StringVar(&policy, "policy", "", "policy used for replay")
	c.MarkFlagsRequiredTogether("before", "after")
	for _, name := range []string{"input", "digest"} {
		_ = c.MarkFlagRequired(name)
	}
	return c
}
