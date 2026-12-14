package cli

import (
	"archive/zip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func publishExport(archive, output, cluster string) (err error) {
	if _, err := os.Lstat(output); !os.IsNotExist(err) {
		return fmt.Errorf("output already exists or is inaccessible")
	}
	staging, err := os.MkdirTemp(filepath.Dir(output), ".export-*")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(staging)) }()
	if err := extractZip(archive, staging); err != nil {
		return err
	}
	_, m, err := artifact.ReadSnapshot(staging, artifact.DefaultLimits())
	if err != nil {
		return err
	}
	if m.ClusterID != cluster {
		return fmt.Errorf("exported snapshot cluster mismatch")
	}
	return os.Rename(staging, output)
}

func extractZip(archive, staging string) error {
	return extractArtifact(archive, staging, false)
}

func extractArtifact(archive, staging string, analysis bool) (err error) {
	reader, err := zip.OpenReader(archive)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	if len(reader.File) > 64 || analysis && len(reader.File) != 2 {
		return fmt.Errorf("archive contains too many files")
	}
	remaining := uint64(maxExportBytes)
	limits := artifact.DefaultLimits()
	for _, file := range reader.File {
		name := file.Name
		if analysis && name != artifact.ManifestFile && name != artifact.AnalysisFile {
			return fmt.Errorf("unexpected analysis archive entry")
		}
		maxSize := limits.MaxSectionBytes
		if name == artifact.ManifestFile {
			maxSize = limits.MaxManifestBytes
		}
		if name == artifact.ClusterFile || name == artifact.AnalysisFile {
			maxSize = int64(limits.MaxRecordBytes) + 1
		}
		if !file.Mode().IsRegular() || !filepath.IsLocal(name) || strings.ContainsAny(name, "/\\") || file.UncompressedSize64 > uint64(maxSize) || file.UncompressedSize64 > remaining {
			return fmt.Errorf("unsafe archive entry or decompressed size limit exceeded")
		}
		remaining -= file.UncompressedSize64
		source, err := file.Open()
		if err != nil {
			return err
		}
		destination, err := os.OpenFile(filepath.Join(staging, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0400)
		if err != nil {
			return errors.Join(err, source.Close())
		}
		n, err := io.Copy(destination, io.LimitReader(source, int64(file.UncompressedSize64)+1))
		if err = errors.Join(err, destination.Sync(), destination.Close(), source.Close()); err != nil {
			return err
		}
		if uint64(n) != file.UncompressedSize64 {
			return fmt.Errorf("archive entry size mismatch")
		}
	}
	return nil
}
