package artifact

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"

	snapshotutil "github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
)

func WriteSnapshot(dir string, snapshot *model.ClusterSnapshot) (result Manifest, err error) {
	if err := snapshot.Validate(); err != nil {
		return Manifest{}, err
	}
	if _, err := os.Lstat(dir); !os.IsNotExist(err) {
		return Manifest{}, fmt.Errorf("artifact destination already exists or is inaccessible")
	}
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return Manifest{}, err
	}
	temp, err := os.MkdirTemp(parent, ".snapshot-*")
	if err != nil {
		return Manifest{}, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(temp)) }()
	if err := os.Chmod(temp, 0700); err != nil {
		return Manifest{}, err
	}
	s := snapshot
	metadata := *s
	metadata.Capabilities.SupportedRPCs = slices.Clone(s.Capabilities.SupportedRPCs)
	slices.Sort(metadata.Capabilities.SupportedRPCs)
	metadata.Nodes, metadata.Targets, metadata.Chains, metadata.ChainTables = nil, nil, nil, nil
	metadata.FailureDomains, metadata.Metrics, metadata.Recoveries = nil, nil, nil
	metadata.Workloads, metadata.Paths, metadata.MissingData = nil, nil, nil
	manifest := Manifest{
		APIVersion: model.SnapshotAPIVersion, ClusterID: s.ClusterID, CreatedAt: s.CreatedAt,
		SourceStart: s.ObservedAt, SourceEnd: s.ObservedAt, Complete: s.Quality.Complete,
		ConfigVersion: s.ConfigVersion, Release: s.Capabilities.Release,
		ParserVersion: parserVersion, NormalizerVersion: model.StateMappingV1,
	}
	writers := map[string]func(string) (uint64, error){
		"cluster": func(path string) (uint64, error) { return 1, writeJSON(path, metadata) },
		"nodes": func(p string) (uint64, error) {
			return writeKeyed(p, s.Nodes, func(v model.ServiceNode) string { return v.ID })
		},
		"targets": func(p string) (uint64, error) {
			return writeKeyed(p, s.Targets, func(v model.Target) string { return v.ID })
		},
		"chains": func(p string) (uint64, error) {
			return writeKeyed(p, s.Chains, func(v model.Chain) string { return v.ID })
		},
		"chainTables": func(p string) (uint64, error) {
			return writeKeyed(p, s.ChainTables, func(v model.ChainTable) string { return v.ID + "@" + v.Version })
		},
		"failureDomains": func(p string) (uint64, error) {
			return writeKeyed(p, s.FailureDomains, func(v model.FailureDomain) string { return v.Type + "/" + v.ID })
		},
		"metricWindows": func(p string) (uint64, error) {
			return writeKeyed(p, s.Metrics, func(v model.TargetMetrics) string {
				return v.TargetID + "/" + v.ChainID + "/" + v.WindowEnd.UTC().Format(time.RFC3339Nano) + "/" + v.WindowStart.UTC().Format(time.RFC3339Nano)
			})
		},
		"recoveryTasks": func(p string) (uint64, error) {
			return writeKeyed(p, s.Recoveries, func(v model.RecoveryTask) string { return v.ID })
		},
		"workloads": func(p string) (uint64, error) {
			return writeKeyed(p, s.Workloads, func(v model.WorkloadRecord) string { return v.ID })
		},
		"paths": func(p string) (uint64, error) {
			return writeKeyed(p, s.Paths, func(v model.PathHealth) string { return v.Path })
		},
		"missingData": func(p string) (uint64, error) {
			return writeKeyed(p, s.MissingData, func(v model.MissingData) string { return v.Source + "/" + v.Resource + "/" + v.Field + "/" + v.Reason })
		},
	}
	for _, item := range snapshotSections() {
		path := filepath.Join(temp, item.Path)
		rows, err := writers[item.Name](path)
		if err != nil {
			return Manifest{}, fmt.Errorf("write section %s: %w", item.Name, err)
		}
		hash, size, err := fileHash(path)
		if err != nil {
			return Manifest{}, err
		}
		manifest.Sections = append(manifest.Sections, Section{Name: item.Name, Path: item.Path, SHA256: hash, Rows: rows, Bytes: size, Required: item.Required})
	}
	if err := finalizeManifest(temp, &manifest); err != nil {
		return Manifest{}, err
	}
	if err := publish(temp, dir); err != nil {
		return Manifest{}, fmt.Errorf("atomically publish snapshot: %w", err)
	}
	return manifest, nil
}

func WriteAnalysis(dir string, analysis *model.AnalysisBundle) (result Manifest, err error) {
	if err := validateAnalysis(analysis); err != nil {
		return Manifest{}, err
	}
	if _, err := os.Lstat(dir); !os.IsNotExist(err) {
		return Manifest{}, fmt.Errorf("artifact destination already exists or is inaccessible")
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return Manifest{}, err
	}
	temp, err := os.MkdirTemp(filepath.Dir(dir), ".analysis-*")
	if err != nil {
		return Manifest{}, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(temp)) }()
	if err := writeJSON(filepath.Join(temp, AnalysisFile), analysis); err != nil {
		return Manifest{}, err
	}
	hash, size, err := fileHash(filepath.Join(temp, AnalysisFile))
	if err != nil {
		return Manifest{}, err
	}
	manifest := analysisManifest(analysis, Section{Name: "analysis", Path: AnalysisFile, SHA256: hash, Rows: 1, Bytes: size, Required: true})
	if err := finalizeManifest(temp, &manifest); err != nil {
		return Manifest{}, err
	}
	if err := publish(temp, dir); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func finalizeManifest(dir string, manifest *Manifest) error {
	manifest.ContentHash = ""
	hash, err := model.CanonicalHash(manifest)
	if err != nil {
		return err
	}
	manifest.ContentHash = hash
	if err := manifest.Validate(); err != nil {
		return err
	}
	return writeJSON(filepath.Join(dir, ManifestFile), manifest)
}

func writeJSON(path string, value any) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0400)
	if err != nil {
		return err
	}
	data, err := json.Marshal(value)
	if err != nil {
		return errors.Join(err, file.Close())
	}
	maxBytes := DefaultLimits().MaxRecordBytes
	if filepath.Base(path) == ManifestFile {
		maxBytes = int(DefaultLimits().MaxManifestBytes) - 1
	}
	if len(data) > maxBytes {
		return errors.Join(fmt.Errorf("JSON exceeds artifact limits"), file.Close())
	}
	if _, err := file.Write(append(data, '\n')); err != nil {
		return errors.Join(err, file.Close())
	}
	return errors.Join(file.Sync(), file.Close())
}

func writeKeyed[T any](path string, rows []T, key func(T) string) (uint64, error) {
	return snapshotutil.WriteSortedJSONL(path, rows, func(left, right T) bool {
		return key(left) < key(right)
	})
}

func fileHash(path string) (string, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	hash := sha256.New()
	size, err := io.Copy(hash, io.LimitReader(file, DefaultLimits().MaxSectionBytes+1))
	if err = errors.Join(err, file.Close()); err != nil {
		return "", 0, err
	}
	if size > DefaultLimits().MaxSectionBytes {
		return "", 0, fmt.Errorf("section too large")
	}
	return "sha256:" + hex.EncodeToString(hash.Sum(nil)), size, nil
}

func analysisManifest(a *model.AnalysisBundle, section Section) Manifest {
	return Manifest{APIVersion: model.AnalysisAPIVersion, ClusterID: a.ClusterID, CreatedAt: a.SnapshotCreatedAt, SourceStart: a.ObservedAt, SourceEnd: a.ObservedAt, Complete: true, ConfigVersion: a.ChainConfigVersion, ParserVersion: "none", NormalizerVersion: a.SimulatorVersion, Sections: []Section{section}}
}

func validateAnalysis(a *model.AnalysisBundle) error {
	if a == nil || a.APIVersion != model.AnalysisAPIVersion || a.ChunkLevelVerified {
		return fmt.Errorf("invalid analysis identity or version")
	}
	in := a.Input
	if a.SnapshotHash != in.SnapshotHash || a.SimulatorVersion != in.SimulatorVersion || a.Seed != in.Seed || a.ChainConfigVersion != in.ChainConfigVersion || a.PolicyHash != in.PolicyHash {
		return fmt.Errorf("analysis input mismatch")
	}
	if err := in.Validate(); err != nil {
		return err
	}
	for _, level := range a.EvidenceLevel {
		if level != model.TopologyDerived && level != model.MetricEstimated {
			return fmt.Errorf("unsupported analysis evidence")
		}
	}
	return nil
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func publish(temp, dir string) error {
	if err := syncDirectory(temp); err != nil {
		return err
	}
	if err := os.Rename(temp, dir); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(dir))
}
