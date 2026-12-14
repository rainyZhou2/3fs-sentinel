package artifact

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"

	"github.com/3fsrf/3fs-reliability-fabric/internal/snapshot"
)

const (
	ManifestFile = "manifest.json"
	ClusterFile  = "cluster.json"
	AnalysisFile = "analysis.json"
)

type Section struct {
	Name     string `json:"name"`
	Path     string `json:"path"`
	SHA256   string `json:"sha256"`
	Rows     uint64 `json:"rows"`
	Bytes    int64  `json:"bytes"`
	Required bool   `json:"required"`
}

type Manifest struct {
	APIVersion        string    `json:"apiVersion"`
	ClusterID         string    `json:"clusterId"`
	CreatedAt         time.Time `json:"createdAt"`
	SourceStart       time.Time `json:"sourceStart"`
	SourceEnd         time.Time `json:"sourceEnd"`
	Complete          bool      `json:"complete"`
	ConfigVersion     string    `json:"configVersion"`
	Release           string    `json:"release,omitempty"`
	ParserVersion     string    `json:"parserVersion"`
	NormalizerVersion string    `json:"normalizerVersion"`
	Sections          []Section `json:"sections"`
	ContentHash       string    `json:"contentHash"`
}

var hashPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

func ValidHash(value string) bool { return hashPattern.MatchString(value) }

func (m Manifest) Section(name string) (Section, bool) {
	for _, section := range m.Sections {
		if section.Name == name {
			return section, true
		}
	}
	return Section{}, false
}

const parserVersion = "3fs-main-e23f2af-v1"

func snapshotSections() []Section {
	return []Section{
		{Name: "cluster", Path: ClusterFile, Required: true},
		{Name: "nodes", Path: "nodes.jsonl", Required: true},
		{Name: "targets", Path: "targets.jsonl", Required: true},
		{Name: "chains", Path: "chains.jsonl", Required: true},
		{Name: "chainTables", Path: "chain-tables.jsonl", Required: true},
		{Name: "failureDomains", Path: "failure-domains.jsonl"},
		{Name: "metricWindows", Path: "metric-windows.jsonl"},
		{Name: "recoveryTasks", Path: "recovery-tasks.jsonl"},
		{Name: "workloads", Path: "workloads.jsonl"},
		{Name: "paths", Path: "paths.jsonl"},
		{Name: "missingData", Path: "missing-data.jsonl"},
	}
}

func (m Manifest) Validate() error { return m.validate(false) }

func (m Manifest) validate(retiring bool) error {
	if strings.TrimSpace(m.ClusterID) == "" || strings.TrimSpace(m.ConfigVersion) == "" || !hashPattern.MatchString(m.ContentHash) || m.CreatedAt.IsZero() || m.SourceStart.IsZero() || m.SourceEnd.Before(m.SourceStart) {
		return fmt.Errorf("invalid manifest identity, time or hash")
	}
	var schema []Section
	switch m.APIVersion {
	case model.SnapshotAPIVersion:
		if m.ParserVersion != parserVersion || m.NormalizerVersion != model.StateMappingV1 {
			return fmt.Errorf("unsupported snapshot parser or normalizer")
		}
		schema = snapshotSections()
	case model.AnalysisAPIVersion:
		// Historical engines may be retired but cannot authorize a current plan.
		legacy := retiring && (m.NormalizerVersion == "recovery-v2" || m.NormalizerVersion == "recovery-v3" || m.NormalizerVersion == "maintenance-v5")
		if m.ParserVersion != "none" || (m.NormalizerVersion != model.SimulatorVersion && !legacy) {
			return fmt.Errorf("unsupported analysis parser or simulator")
		}
		schema = []Section{{Name: "analysis", Path: AnalysisFile, Required: true}}
	default:
		return fmt.Errorf("unsupported artifact version")
	}
	if len(m.Sections) > len(schema) {
		return fmt.Errorf("too many sections")
	}
	matched := 0
	for _, expected := range schema {
		actual, ok := m.Section(expected.Name)
		if !ok {
			if expected.Required {
				return fmt.Errorf("missing required section %s", expected.Name)
			}
			continue
		}
		if actual.Path != expected.Path || actual.Required != expected.Required || !hashPattern.MatchString(actual.SHA256) || actual.Bytes < 0 || (strings.HasSuffix(actual.Path, ".json") && actual.Rows != 1) {
			return fmt.Errorf("invalid section %s", expected.Name)
		}
		matched++
	}
	if matched != len(m.Sections) {
		return fmt.Errorf("unknown or duplicate section")
	}
	return nil
}

type Limits struct {
	MaxManifestBytes int64
	MaxSectionBytes  int64
	MaxRecordBytes   int
	MaxRows          uint64
}

func DefaultLimits() Limits {
	return Limits{MaxManifestBytes: 4 << 20, MaxSectionBytes: snapshot.MaxSectionBytes, MaxRecordBytes: snapshot.MaxRecordBytes, MaxRows: snapshot.MaxRows}
}
