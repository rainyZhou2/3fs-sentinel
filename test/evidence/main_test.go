package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/clickhouse"
)

func TestSplit(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "parts")
	input := `{"readMetric":"r","writeMetric":"w","maxTotalRows":24000000,"targetAliases":{"a":"1","b":"2","c":"3"},"tagChains":{"a":"10"},"targetChains":{"2":"20"}}`
	if err := split(t.Context(), strings.NewReader(input), dir); err != nil {
		t.Fatal(err)
	}
	root, err := os.ReadFile(filepath.Join(dir, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := clickhouse.LoadConfigWithShards(t.Context(), root, "test", func(_ context.Context, name string) ([]byte, error) {
		return os.ReadFile(filepath.Join(dir, name+".json"))
	})
	if err != nil || len(cfg.TargetAliases) != 3 || cfg.TagChains["a"] != "10" || cfg.TagChains["b"] != "20" || cfg.TagChains["c"] != "" {
		t.Fatal(err)
	}
	if err := split(t.Context(), strings.NewReader(input), dir); err == nil {
		t.Fatal("overwrote release")
	}
	for _, invalid := range []string{
		strings.Replace(input, `"a":"1"`, `"a":"1","a":"2"`, 1),
		strings.Replace(input, `"a":"1"`, `"a":"2"`, 1),
		strings.Replace(input, `"maxTotalRows"`, `"maxRows"`, 1),
		strings.Replace(input, `"maxTotalRows"`, `"dsn":"invalid","maxTotalRows"`, 1),
	} {
		if err := split(t.Context(), strings.NewReader(invalid), filepath.Join(t.TempDir(), "tmp")); err == nil {
			t.Fatal("accepted invalid mapping")
		}
	}
}
