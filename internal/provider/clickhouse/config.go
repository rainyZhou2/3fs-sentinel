package clickhouse

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	strict "sigs.k8s.io/json"
)

const (
	QueryUpstream = "upstream"
	QueryBatched  = "batched"

	maxShards      = 128
	maxShardBytes  = 64 << 20
	maxShardTags   = 500_000
	maxBatchRows   = 1_000_000
	maxCaptureRows = 64_000_000
)

type shardRef struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
}

type tagBinding struct {
	ExpectedInstanceHashes []string `json:"expectedInstanceHashes,omitempty"`
	Target                 string   `json:"targetId"`
	Chain                  *string  `json:"chainId,omitempty"`
}

type FileConfig struct {
	ExpectedInstanceHashes map[string][]string `json:"expectedInstanceHashes,omitempty"`
	QueryMode              string              `json:"queryMode,omitempty"`
	MaxReadRows            uint64              `json:"maxReadRows,omitempty"`
	TagShards              []shardRef          `json:"tagShards,omitempty"`
	MaxTotalRows           uint64              `json:"maxTotalRows,omitempty"`
	MaxGap                 time.Duration       `json:"maxGap"`
	ReadMetric             string              `json:"readMetric"`
	WriteMetric            string              `json:"writeMetric"`
	TargetAliases          map[string]string   `json:"targetAliases,omitempty"`
	TagChains              map[string]string   `json:"tagChains,omitempty"`
	TargetChains           map[string]string   `json:"targetChains,omitempty"`
	Window                 time.Duration       `json:"window"`
	MaxRows                uint64              `json:"maxRows,omitempty"`
	Timeout                time.Duration       `json:"timeout"`
	MaxConcurrent          int                 `json:"maxConcurrent"`
}

func LoadConfig(data []byte, dsn string) (Config, error) {
	return LoadConfigWithShards(context.Background(), data, dsn, nil)
}

func LoadConfigWithShards(ctx context.Context, data []byte, dsn string, read func(context.Context, string) ([]byte, error)) (Config, error) {
	value, err := parseConfig(data)
	if err != nil {
		return Config{}, err
	}
	if dsn == "" {
		return Config{}, fmt.Errorf("ClickHouse DSN secret is empty")
	}
	if value.TagShards != nil || value.MaxTotalRows > 0 {
		if read == nil || len(value.TagShards) == 0 || len(value.TagShards) > maxShards ||
			value.MaxTotalRows == 0 || value.MaxTotalRows > maxCaptureRows || value.MaxRows != 0 ||
			value.ExpectedInstanceHashes != nil || value.TargetAliases != nil || value.TargetChains != nil || value.TagChains != nil {
			return Config{}, fmt.Errorf("expected tagShards and maxTotalRows without inline aliases or maxRows")
		}
		if err := value.resolve(ctx, read); err != nil {
			return Config{}, err
		}
	}
	cfg := value.config(dsn)
	err = cfg.validate()
	return cfg, err
}

func parseConfig(data []byte) (FileConfig, error) {
	var value FileConfig
	if !utf8.Valid(data) {
		return value, fmt.Errorf("invalid ClickHouse configuration encoding")
	}
	if issues, err := strict.UnmarshalStrict(data, &value); err != nil || len(issues) != 0 {
		return FileConfig{}, fmt.Errorf("invalid ClickHouse configuration")
	}
	return value, nil
}

func (value FileConfig) config(dsn string) Config {
	return Config{
		ExpectedInstanceHashes: value.ExpectedInstanceHashes, QueryMode: value.QueryMode, MaxReadRows: value.MaxReadRows,
		MaxGap: value.MaxGap, DSN: dsn, ReadMetric: value.ReadMetric, WriteMetric: value.WriteMetric,
		TargetAliases: value.TargetAliases, TargetChains: value.TargetChains, TagChains: value.TagChains,
		Window: value.Window, MaxRows: value.MaxRows, MaxTotalRows: value.MaxTotalRows,
		Timeout: value.Timeout, MaxConcurrent: value.MaxConcurrent,
	}
}

func (f *FileConfig) resolve(ctx context.Context, read func(context.Context, string) ([]byte, error)) error {
	seen := make(map[string]bool, len(f.TagShards))
	f.TargetAliases = make(map[string]string)
	f.TagChains = make(map[string]string)
	remaining := maxShardBytes
	for i, ref := range f.TagShards {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ref.Name == "" || seen[ref.Name] || len(ref.SHA256) != sha256.Size*2 {
			return fmt.Errorf("invalid or duplicate ClickHouse tag shard %d", i)
		}
		seen[ref.Name] = true
		part, err := read(ctx, ref.Name)
		if err != nil {
			return fmt.Errorf("read ClickHouse tag shard %d: %w", i, err)
		}
		if len(part) == 0 || len(part) > 1<<20 || len(part) > remaining || !utf8.Valid(part) {
			return fmt.Errorf("invalid ClickHouse tag shard %d size or encoding", i)
		}
		remaining -= len(part)
		sum := sha256.Sum256(part)
		if hex.EncodeToString(sum[:]) != ref.SHA256 {
			return fmt.Errorf("ClickHouse tag shard %d digest mismatch", i)
		}
		var tags map[string]tagBinding
		if issues, err := strict.UnmarshalStrict(part, &tags); err != nil || len(issues) != 0 || len(tags) == 0 || len(tags)+len(f.TargetAliases) > maxShardTags {
			return fmt.Errorf("invalid or oversized ClickHouse tag shard %d", i)
		}
		for tag, v := range tags {
			if _, exists := f.TargetAliases[tag]; exists {
				return fmt.Errorf("repeated ClickHouse tag in shard %d", i)
			}
			f.TargetAliases[tag] = v.Target
			if v.ExpectedInstanceHashes != nil {
				if f.ExpectedInstanceHashes == nil {
					f.ExpectedInstanceHashes = make(map[string][]string)
				}
				f.ExpectedInstanceHashes[tag] = v.ExpectedInstanceHashes
			}
			if v.Chain != nil {
				f.TagChains[tag] = *v.Chain
			}
		}
	}
	return ctx.Err()
}

func (c *Config) validate() error {
	if c.DSN == "" {
		return fmt.Errorf("ClickHouse DSN secret is empty")
	}
	return c.validateMapping()
}

func (c *Config) validateMapping() error {
	limit := 100_000
	if c.QueryMode != "" && c.QueryMode != QueryBatched && c.QueryMode != QueryUpstream {
		return fmt.Errorf("invalid ClickHouse query mode")
	}
	if c.MaxTotalRows > 0 {
		if c.MaxRows != 0 || c.MaxTotalRows > maxCaptureRows || c.MaxReadRows > maxCaptureRows {
			return fmt.Errorf("invalid ClickHouse total row budget")
		}
		limit = maxShardTags
	} else if c.QueryMode == QueryUpstream || c.MaxReadRows > maxBatchRows {
		return fmt.Errorf("upstream mode or read budget above 1000000 requires sharded configuration")
	}
	if c.ReadMetric == "" || c.WriteMetric == "" || c.ReadMetric == c.WriteMetric || len(c.TargetAliases) == 0 || len(c.TargetAliases) > limit {
		return fmt.Errorf("distinct metric names and target aliases required")
	}
	if c.Timeout == 0 {
		c.Timeout = 20 * time.Second
	}
	if c.Window == 0 {
		c.Window = 30 * time.Minute
	}
	if c.MaxGap == 0 {
		c.MaxGap = min(time.Minute, c.Window/4)
	}
	if c.MaxRows == 0 && c.MaxTotalRows == 0 {
		c.MaxRows = maxBatchRows
	}
	if c.Timeout < time.Second || c.Timeout > 2*time.Minute || c.Window%time.Second != 0 || c.Window < 4*time.Second || c.Window > 24*time.Hour || c.MaxGap < time.Second || c.MaxGap > c.Window/2 || c.MaxRows > maxBatchRows || c.MaxConcurrent < 0 || c.MaxConcurrent > 16 {
		return fmt.Errorf("invalid ClickHouse query budget")
	}
	valid := func(s string) bool {
		return s != "" && len(s) <= 512 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n")
	}
	if !valid(c.ReadMetric) || !valid(c.WriteMetric) {
		return fmt.Errorf("invalid metric name")
	}
	if c.ExpectedInstanceHashes != nil {
		if len(c.ExpectedInstanceHashes) != len(c.TargetAliases) {
			return fmt.Errorf("expected instance inventory must cover every tag")
		}
		for tag, hashes := range c.ExpectedInstanceHashes {
			if _, ok := c.TargetAliases[tag]; !ok || len(hashes) == 0 || len(hashes) > 1<<19 {
				return fmt.Errorf("invalid ClickHouse instance inventory")
			}
			for i, h := range hashes {
				if len(h) != 2*sha256.Size || strings.ToLower(h) != h || i > 0 && h <= hashes[i-1] {
					return fmt.Errorf("expected sorted, distinct lowercase SHA-256 instance hashes")
				}
				if _, err := hex.DecodeString(h); err != nil {
					return fmt.Errorf("invalid ClickHouse instance digest")
				}
			}
		}
	}
	targets := map[string]bool{}
	for tag, id := range c.TargetAliases {
		targets[id] = true
		if !valid(tag) || !valid(id) {
			return fmt.Errorf("invalid target mapping")
		}
	}
	for id, chain := range c.TargetChains {
		if !targets[id] || !valid(chain) {
			return fmt.Errorf("invalid target chain mapping")
		}
	}
	for tag, chain := range c.TagChains {
		id, ok := c.TargetAliases[tag]
		if !ok || !valid(chain) || c.TargetChains[id] != "" {
			return fmt.Errorf("invalid or ambiguous tag chain mapping")
		}
	}
	return nil
}

func (c Config) scope(tag string) (target, chain string) {
	target = c.TargetAliases[tag]
	chain = c.TagChains[tag]
	if chain == "" {
		chain = c.TargetChains[target]
	}
	return target, chain
}

func (c Config) ReadRowBudget() uint64 {
	if c.MaxReadRows != 0 {
		return c.MaxReadRows
	}
	if c.MaxTotalRows != 0 {
		return c.MaxTotalRows
	}
	return c.MaxRows
}
