package clickhouse

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// SplitConfig packages a verified tag inventory offline. The digest covers
// the exact bytes supplied to the reader, including any trailing newline.
func SplitConfig(ctx context.Context, raw []byte) ([]byte, map[string][]byte, error) {
	if len(raw) > maxShardBytes {
		return nil, nil, fmt.Errorf("ClickHouse tag inventory exceeds size budget")
	}
	value, err := parseConfig(raw)
	if err != nil {
		return nil, nil, err
	}
	if value.TagShards != nil || value.MaxTotalRows == 0 {
		return nil, nil, fmt.Errorf("expected inline mappings and maxTotalRows")
	}
	cfg := value.config("")
	if err := cfg.validateMapping(); err != nil {
		return nil, nil, err
	}
	if _, err := cfg.batches(); err != nil {
		return nil, nil, err
	}
	tags := slices.Sorted(maps.Keys(value.TargetAliases))
	parts := make(map[string][]byte)
	var buf strings.Builder
	remaining := maxShardBytes
	for i, tag := range tags {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		id, chain := cfg.scope(tag)
		binding := tagBinding{Target: id, ExpectedInstanceHashes: cfg.ExpectedInstanceHashes[tag]}
		if chain != "" {
			binding.Chain = &chain
		}
		key, err := json.Marshal(tag)
		if err != nil {
			return nil, nil, err
		}
		row, err := json.Marshal(binding)
		if err != nil {
			return nil, nil, err
		}
		if buf.Len() == 0 {
			buf.WriteByte('{')
		} else {
			buf.WriteByte(',')
		}
		buf.Write(key)
		buf.WriteByte(':')
		buf.Write(row)
		if buf.Len() < 768<<10 && i < len(tags)-1 {
			continue
		}
		buf.WriteByte('}')
		part := []byte(buf.String())
		remaining -= len(part)
		if len(part) > 1<<20 || remaining < 0 || len(parts) >= maxShards {
			return nil, nil, fmt.Errorf("ClickHouse tag shard capacity exceeded")
		}
		hash := sha256.Sum256(part)
		digest := hex.EncodeToString(hash[:])
		name := "3fsrf-tags-" + digest[:32]
		if _, exists := parts[name]; exists {
			return nil, nil, fmt.Errorf("ClickHouse tag shard name conflict")
		}
		parts[name] = part
		value.TagShards = append(value.TagShards, shardRef{Name: name, SHA256: digest})
		buf.Reset()
	}
	value.TargetAliases, value.TagChains, value.TargetChains, value.ExpectedInstanceHashes = nil, nil, nil, nil
	root, err := json.MarshalIndent(value, "", "  ")
	return root, parts, err
}
