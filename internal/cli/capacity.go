package cli

import (
	"context"
	"errors"
	"maps"
	"math/bits"
	"os"
	"path/filepath"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/retention"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"github.com/spf13/cobra"
)

type capacityReport struct {
	Version                    string              `json:"version"`
	ObservedAt                 time.Time           `json:"observedAt"`
	SnapshotHash               string              `json:"snapshotHash"`
	Sections                   map[string]uint64   `json:"sections"`
	SectionBytes               uint64              `json:"sectionBytes"`
	ManifestBytes              uint64              `json:"manifestBytes"`
	Interval                   string              `json:"interval"`
	Retention                  string              `json:"retention"`
	Volume                     *artifact.Volume    `json:"volume,omitempty"`
	Inventory                  *artifact.Inventory `json:"inventory,omitempty"`
	RequiredIncludingProtected *uint64             `json:"requiredIncludingProtectedBytes,omitempty"`
	retention.Budget
	Fits        bool     `json:"fits"`
	Blockers    []string `json:"blockers,omitempty"`
	Limitations []string `json:"limitations"`
}

func capacityCommand() *cobra.Command {
	var input, root, pinFile string
	var interval, ttl, timeout time.Duration
	var available, reserve uint64
	cmd := &cobra.Command{Use: "capacity", Short: "Estimate artifact volume headroom for one capture stream without writing or pruning", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		userBytes := cmd.Flags().Changed("available-bytes")
		if input == "" || cmd.Flags().Changed("artifact-root") && root == "" || root == "" && (!userBytes || pinFile != "") || timeout < time.Second || timeout > 5*time.Minute || cmd.Flags().Changed("pins-file") && pinFile == "" {
			return exit(2, errors.New("supply an artifact root or available bytes, pins require a root, timeout must be 1s..5m"))
		}
		if err := retention.ValidateDurations(interval, ttl); err != nil {
			return exit(2, err)
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
		defer cancel()
		manifestPath := filepath.Join(input, artifact.ManifestFile)
		before, err := os.Lstat(manifestPath)
		if err != nil {
			return exit(3, err)
		}
		m, err := artifact.ReadManifest(input, artifact.DefaultLimits())
		if err != nil {
			return exit(3, err)
		}
		if m.APIVersion != model.SnapshotAPIVersion || !m.Complete {
			return exit(3, errors.New("a complete representative snapshot is required"))
		}
		if err := artifact.VerifySections(ctx, input, m); err != nil {
			return exit(3, err)
		}
		stat, err := os.Lstat(manifestPath)
		if err != nil {
			return exit(3, err)
		}
		if !os.SameFile(stat, before) || !stat.ModTime().Equal(before.ModTime()) || stat.Size() != before.Size() || !stat.Mode().IsRegular() || stat.Size() <= 0 || stat.Size() > artifact.DefaultLimits().MaxManifestBytes {
			return exit(3, errors.New("invalid or changed manifest"))
		}
		r := capacityReport{Version: "v1", SnapshotHash: m.ContentHash, Sections: map[string]uint64{}, Interval: interval.String(), Retention: ttl.String(), ManifestBytes: uint64(stat.Size()),
			Limitations: []string{"one fixed-size snapshot stream, one sweep delay and one staging copy, no credit for cleanup", "excludes new analyses, extra pins, filesystem overhead, quotas and other writers", "metadata observations are not atomic, write access and sustained capacity are unverified"}}
		for _, s := range m.Sections {
			r.Sections[s.Name] = uint64(s.Bytes)
			r.SectionBytes += uint64(s.Bytes)
		}
		if root != "" {
			store := artifact.Store{Root: root}
			if pinFile != "" {
				pins, err := artifact.ReadPins(pinFile)
				if err != nil {
					return exit(3, err)
				}
				inventory, err := store.Inventory(ctx, time.Now().Add(-ttl), pins)
				if err != nil {
					return exit(3, err)
				}
				current, err := artifact.ReadPins(pinFile)
				if err != nil {
					return exit(3, err)
				}
				if !maps.Equal(pins, current) {
					return exit(3, errors.New("retention references changed during inventory"))
				}
				r.Inventory = &inventory
				r.Limitations = append(r.Limitations, "protected size covers only supplied references, no Kubernetes lookup")
			}
			v, err := store.Volume()
			if err != nil {
				return exit(3, err)
			}
			r.Volume = &v
			if !userBytes || v.AvailableBytes < available {
				available = v.AvailableBytes
			}
			if v.ReadOnly {
				r.Blockers = append(r.Blockers, "ReadOnlyVolume")
			}
		} else {
			r.Limitations = append(r.Limitations, "available bytes supplied by caller, filesystem unverified")
		}
		if r.Inventory == nil {
			r.Limitations = append(r.Limitations, "protected inventory unknown")
		}
		r.Budget, err = retention.Estimate(r.SectionBytes, r.ManifestBytes, available, reserve, interval, ttl)
		if err != nil {
			return exit(2, err)
		}
		if r.Inventory != nil {
			total, carry := bits.Add64(r.RequiredFreeBytes, r.Inventory.ProtectedBytes, 0)
			if carry != 0 {
				return exit(2, errors.New("protected capacity overflow"))
			}
			r.RequiredIncludingProtected = &total
		}
		if r.ShortfallBytes > 0 {
			r.Blockers = append(r.Blockers, "InsufficientSpace")
		}
		if err := ctx.Err(); err != nil {
			return exit(3, err)
		}
		r.ObservedAt = time.Now().UTC()
		r.Fits = len(r.Blockers) == 0
		if err := printJSON(cmd, r); err != nil {
			return err
		}
		if !r.Fits {
			return exit(10, errors.New("artifact capacity check blocked"))
		}
		return nil
	}}
	f := cmd.Flags()
	f.StringVar(&input, "input", "", "complete snapshot directory")
	f.DurationVar(&interval, "interval", 0, "configured capture interval")
	f.DurationVar(&ttl, "retention", 168*time.Hour, "configured retention age")
	f.StringVar(&root, "artifact-root", "", "existing local controller artifact root")
	f.StringVar(&pinFile, "pins-file", "", "explicit inventory of protected hashes for this root")
	f.Uint64Var(&available, "available-bytes", 0, "available free bytes, caps the measured free space when a root is supplied")
	f.Uint64Var(&reserve, "reserve-bytes", 0, "extra bytes for concurrent workloads, analyses and safety margin")
	f.DurationVar(&timeout, "timeout", time.Minute, "verification and scan deadline")
	_ = cmd.MarkFlagRequired("input")
	_ = cmd.MarkFlagRequired("interval")
	return cmd
}
