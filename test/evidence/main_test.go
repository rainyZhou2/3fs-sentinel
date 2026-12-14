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

func TestUpstreamPreflight(t *testing.T) {
	inventory := `{"queryMode":"upstream","maxReadRows":122,"maxTotalRows":120,"readMetric":"r","writeMetric":"w","targetAliases":{"x":"1","y":"2"}}`
	estimate := "3fs\tcounters\t3\t120\t13\n"
	for _, test := range []struct {
		name, input, estimate string
		ok                    bool
	}{
		{"exact", inventory, estimate, true},
		{"inherits result budget", strings.Replace(inventory, `"maxReadRows":122,`, "", 1), estimate, false},
		{"external table exceeds budget", inventory, strings.Replace(estimate, "120", "121", 1), false},
		{"overflow", inventory, strings.Replace(estimate, "120", "18446744073709551615", 1), false},
		{"empty", inventory, "3fs\tcounters\t0\t0\t0", false},
		{"wrong table", inventory, strings.Replace(estimate, "counters", "other", 1), false},
		{"multiple results", inventory, estimate + estimate, false},
		{"bad marks", inventory, "3fs\tcounters\t1\t120\t-", false},
		{"oversized", inventory, strings.Repeat("0", 1025), false},
		{"batched", strings.Replace(inventory, "upstream", "batched", 1), estimate, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := preflight(t.Context(), []byte(test.input), strings.NewReader(test.estimate))
			if (err == nil) != test.ok {
				t.Fatal(err)
			}
		})
	}
}
