package artifact

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf8"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"sigs.k8s.io/json"
)

func openDirectory(dir string) (*os.Root, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("artifact directory is required")
	}
	dir = filepath.Clean(dir)
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("artifact is not a directory")
	}
	return os.OpenRoot(dir)
}

func openRegular(root *os.Root, name string, max int64) (*os.File, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > max {
		return nil, fmt.Errorf("invalid file type or size for %s", name)
	}
	file, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	current, err := file.Stat()
	if err != nil || !os.SameFile(info, current) || current.Size() != info.Size() {
		return nil, errors.Join(fmt.Errorf("file changed while opening %s", name), err, file.Close())
	}
	return file, nil
}

func strictObject(data []byte, v any) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || data[0] != '{' || !utf8.Valid(data) {
		return fmt.Errorf("expected a UTF-8 JSON object")
	}
	problems, err := json.UnmarshalStrict(data, v)
	if err != nil {
		return err
	}
	return errors.Join(problems...)
}

func ReadManifest(dir string, limits Limits) (Manifest, error) {
	return loadManifest(dir, limits, false)
}

func loadManifest(dir string, limits Limits, retiring bool) (Manifest, error) {
	root, err := openDirectory(dir)
	if err != nil {
		return Manifest{}, err
	}
	defer root.Close()
	return readManifest(root, limits, retiring)
}

func readManifest(root *os.Root, limits Limits, retiring bool) (Manifest, error) {
	var m Manifest
	defaults := DefaultLimits()
	if limits.MaxManifestBytes <= 0 || limits.MaxManifestBytes > defaults.MaxManifestBytes || limits.MaxRecordBytes <= 0 || limits.MaxRecordBytes > defaults.MaxRecordBytes || limits.MaxSectionBytes <= 0 || limits.MaxSectionBytes > defaults.MaxSectionBytes || limits.MaxRows == 0 || limits.MaxRows > defaults.MaxRows {
		return m, fmt.Errorf("invalid artifact limits")
	}
	file, err := openRegular(root, ManifestFile, limits.MaxManifestBytes)
	if err != nil {
		return m, err
	}
	data, err := io.ReadAll(io.LimitReader(file, limits.MaxManifestBytes+1))
	if err = errors.Join(err, file.Close()); err != nil {
		return m, err
	}
	if int64(len(data)) > limits.MaxManifestBytes {
		return m, fmt.Errorf("manifest too large")
	}
	if err := strictObject(data, &m); err != nil {
		return m, err
	}
	if err := m.validate(retiring); err != nil {
		return m, err
	}
	hash, err := model.CanonicalHash(manifestWithoutHash(m))
	if err != nil {
		return m, err
	}
	if hash != m.ContentHash {
		return m, fmt.Errorf("manifest hash mismatch")
	}
	for _, s := range m.Sections {
		info, err := root.Lstat(s.Path)
		if err != nil {
			return m, err
		}
		if !info.Mode().IsRegular() || info.Size() != s.Bytes {
			return m, fmt.Errorf("invalid section file %s or size mismatch", s.Name)
		}
		if s.Rows > limits.MaxRows || s.Bytes > limits.MaxSectionBytes || (strings.HasSuffix(s.Path, ".json") && s.Bytes > int64(limits.MaxRecordBytes)+1) {
			return m, fmt.Errorf("section %s exceeds limits", s.Name)
		}
	}
	dir, err := root.Open(".")
	if err != nil {
		return m, err
	}
	entries, err := dir.Readdirnames(len(m.Sections) + 2)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	if err = errors.Join(err, dir.Close()); err != nil {
		return m, err
	}
	if len(entries) != len(m.Sections)+1 {
		return m, fmt.Errorf("unexpected artifact directory contents")
	}
	return m, nil
}

func readSection(root *os.Root, s Section, decode func(io.Reader) error) error {
	file, err := openRegular(root, s.Path, s.Bytes)
	if err != nil {
		return err
	}
	digest := sha256.New()
	source := &io.LimitedReader{R: file, N: s.Bytes + 1}
	err = decode(io.TeeReader(source, digest))
	if err = errors.Join(err, file.Close()); err != nil {
		return fmt.Errorf("read section %s: %w", s.Name, err)
	}
	if source.N != 1 || s.SHA256 != "sha256:"+hex.EncodeToString(digest.Sum(nil)) {
		return fmt.Errorf("section %s hash or size mismatch", s.Name)
	}
	return nil
}

func readObject(root *os.Root, s Section, limits Limits, dst any) error {
	return readSection(root, s, func(r io.Reader) error {
		data, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		if len(bytes.TrimSuffix(data, []byte{'\n'})) > limits.MaxRecordBytes {
			return fmt.Errorf("oversized JSON record")
		}
		return strictObject(data, dst)
	})
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func readJSONL[T any](ctx context.Context, root *os.Root, s Section, limits Limits, dst *[]T) error {
	return readSection(root, s, func(r io.Reader) error {
		scan := bufio.NewScanner(contextReader{ctx, r})
		scan.Buffer(make([]byte, min(65536, limits.MaxRecordBytes+1)), limits.MaxRecordBytes+1)
		var n uint64
		for scan.Scan() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if n >= s.Rows {
				return fmt.Errorf("unexpected extra row")
			}
			var v T
			if err := strictObject(scan.Bytes(), &v); err != nil {
				return fmt.Errorf("row %d: %w", n+1, err)
			}
			*dst = append(*dst, v)
			n++
		}
		if err := scan.Err(); err != nil {
			return err
		}
		if n != s.Rows {
			return fmt.Errorf("expected %d rows, got %d", s.Rows, n)
		}
		return nil
	})
}

func ReadSnapshot(dir string, limits Limits) (*model.ClusterSnapshot, Manifest, error) {
	return readSnapshot(context.Background(), dir, "", limits)
}

// ReadSnapshotAt pins the manifest before decoding so a replaced directory
// cannot increase the workload accepted by a caller's admission check.
func ReadSnapshotAt(ctx context.Context, dir, hash string, limits Limits) (*model.ClusterSnapshot, Manifest, error) {
	if !ValidHash(hash) {
		return nil, Manifest{}, fmt.Errorf("invalid snapshot hash")
	}
	return readSnapshot(ctx, dir, hash, limits)
}

func readSnapshot(ctx context.Context, dir, hash string, limits Limits) (*model.ClusterSnapshot, Manifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, Manifest{}, err
	}
	root, err := openDirectory(dir)
	if err != nil {
		return nil, Manifest{}, err
	}
	defer root.Close()
	m, err := readManifest(root, limits, false)
	if err != nil {
		return nil, m, err
	}
	if hash != "" && hash != m.ContentHash {
		return nil, m, fmt.Errorf("snapshot content address mismatch")
	}
	if m.APIVersion != model.SnapshotAPIVersion {
		return nil, m, fmt.Errorf("expected snapshot")
	}
	var v model.ClusterSnapshot
	cluster, _ := m.Section("cluster")
	if err := readObject(root, cluster, limits, &v); err != nil {
		return nil, m, err
	}
	if v.APIVersion != m.APIVersion || v.ClusterID != m.ClusterID || v.ConfigVersion != m.ConfigVersion || v.Quality.Complete != m.Complete || v.Capabilities.Release != m.Release || !v.CreatedAt.Equal(m.CreatedAt) || !v.ObservedAt.Equal(m.SourceStart) || !v.ObservedAt.Equal(m.SourceEnd) {
		return nil, m, fmt.Errorf("cluster metadata does not match manifest")
	}
	if v.Nodes != nil || v.Targets != nil || v.Chains != nil || v.ChainTables != nil || v.FailureDomains != nil || v.Metrics != nil || v.Recoveries != nil || v.Workloads != nil || v.Paths != nil || v.MissingData != nil {
		return nil, m, fmt.Errorf("embedded sections in cluster metadata")
	}
	for _, s := range m.Sections {
		if err := ctx.Err(); err != nil {
			return nil, m, err
		}
		switch s.Name {
		case "cluster":
			continue
		case "nodes":
			err = readJSONL(ctx, root, s, limits, &v.Nodes)
		case "targets":
			err = readJSONL(ctx, root, s, limits, &v.Targets)
		case "chains":
			err = readJSONL(ctx, root, s, limits, &v.Chains)
		case "chainTables":
			err = readJSONL(ctx, root, s, limits, &v.ChainTables)
		case "failureDomains":
			err = readJSONL(ctx, root, s, limits, &v.FailureDomains)
		case "metricWindows":
			err = readJSONL(ctx, root, s, limits, &v.Metrics)
		case "recoveryTasks":
			err = readJSONL(ctx, root, s, limits, &v.Recoveries)
		case "workloads":
			err = readJSONL(ctx, root, s, limits, &v.Workloads)
		case "paths":
			err = readJSONL(ctx, root, s, limits, &v.Paths)
		case "missingData":
			err = readJSONL(ctx, root, s, limits, &v.MissingData)
		default:
			return nil, m, fmt.Errorf("unsupported section")
		}
		if err != nil {
			return nil, m, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, m, err
	}
	if err := v.Validate(); err != nil {
		return nil, m, fmt.Errorf("snapshot validation: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, m, err
	}
	return &v, m, nil
}

func ReadAnalysis(dir string, limits Limits) (*model.AnalysisBundle, error) {
	a, _, err := ReadAnalysisWithManifest(dir, limits)
	return a, err
}

func ReadAnalysisWithManifest(dir string, limits Limits) (*model.AnalysisBundle, Manifest, error) {
	root, err := openDirectory(dir)
	if err != nil {
		return nil, Manifest{}, err
	}
	defer root.Close()
	m, err := readManifest(root, limits, false)
	if err != nil {
		return nil, m, err
	}
	if m.APIVersion != model.AnalysisAPIVersion {
		return nil, m, fmt.Errorf("expected analysis")
	}
	var a model.AnalysisBundle
	if err := readObject(root, m.Sections[0], limits, &a); err != nil {
		return nil, m, err
	}
	if err := validateAnalysis(&a); err != nil {
		return nil, m, err
	}
	expected := analysisManifest(&a, m.Sections[0])
	hash, err := model.CanonicalHash(expected)
	if err != nil {
		return nil, m, err
	}
	if hash != m.ContentHash {
		return nil, m, fmt.Errorf("analysis metadata does not match manifest")
	}
	return &a, m, nil
}

func manifestWithoutHash(m Manifest) Manifest { m.ContentHash = ""; return m }

// VerifySections checks the bytes behind an already validated manifest.
// A hot query must still detect removal, truncation or same-length changes.
func VerifySections(ctx context.Context, dir string, m Manifest) error {
	if err := m.Validate(); err != nil {
		return err
	}
	root, err := openDirectory(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	buf := make([]byte, 128<<10)
	for _, section := range m.Sections {
		err = readSection(root, section, func(r io.Reader) error {
			for {
				if err := ctx.Err(); err != nil {
					return err
				}
				_, err := r.Read(buf)
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
			}
		})
		if err != nil {
			return err
		}
	}
	return nil
}
