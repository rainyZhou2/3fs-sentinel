//go:build clickhouseintegration

package clickhouse_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	ch "github.com/3fsrf/3fs-reliability-fabric/internal/provider/clickhouse"
	driver "github.com/ClickHouse/clickhouse-go/v2"
)

const (
	samplePositions = 20_481
	fullPositions   = 300_000
)

func dsn(t *testing.T, user string) string {
	t.Helper()
	if _, err := os.Stat("/.dockerenv"); err != nil {
		t.Fatal("use the isolated test runner")
	}
	ifaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp != 0 && iface.Flags&net.FlagLoopback == 0 {
			t.Fatal("found a non-loopback network", iface.Name)
		}
	}
	token := os.Getenv("RF_COUNTERS_TEST_TOKEN")
	if raw, err := hex.DecodeString(token); err != nil || len(raw) != 32 {
		t.Fatal("missing one-time test credential")
	}
	return "clickhouse://" + user + ":" + token + "@127.0.0.1:9000/default?dial_timeout=2s&read_timeout=10s"
}

func end() time.Time { return time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC) }

func collect(t *testing.T, cfg ch.Config) (model.Fragment, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 105*time.Second)
	defer cancel()
	return (ch.Provider{Config: cfg, Now: end}).Collect(ctx, model.CollectInput{ClusterID: "isolated"})
}

func instances(ids ...string) []string {
	keys := make([]string, len(ids))
	for i, id := range ids {
		digest := sha256.Sum256([]byte(`["","` + id + `","","","","","",""]`))
		keys[i] = hex.EncodeToString(digest[:])
	}
	slices.Sort(keys)
	return keys
}

func inventory(t *testing.T, sharded bool, tagCount int) ch.Config {
	t.Helper()
	value := ch.FileConfig{
		ReadMetric: "reads", WriteMetric: "writes", MaxConcurrent: 3, Timeout: 20 * time.Second,
		Window: time.Minute, MaxGap: 10 * time.Second,
		ExpectedInstanceHashes: make(map[string][]string, tagCount), TargetAliases: make(map[string]string, tagCount), TagChains: make(map[string]string, tagCount),
	}
	expected := instances("one")
	for i := range tagCount {
		id := strconv.Itoa(i)
		value.ExpectedInstanceHashes["tag-"+id] = expected
		value.TargetAliases["tag-"+id] = "disk-" + strconv.Itoa(i%12288)
		value.TagChains["tag-"+id] = "chain-" + strconv.Itoa(i/3)
	}
	if tagCount == fullPositions {
		value.Window = 30 * time.Minute
		value.MaxGap = time.Minute
		value.Timeout = 90 * time.Second
		value.MaxTotalRows = 24_000_000
	} else if sharded {
		value.MaxTotalRows = 5_500_000
	} else {
		value.MaxRows = 1_000_000
	}
	if sharded && os.Getenv("RF_COUNTERS_LAYOUT") == ch.QueryUpstream {
		value.QueryMode = ch.QueryUpstream
		value.MaxReadRows = value.MaxTotalRows
		value.MaxTotalRows = uint64(tagCount) * uint64(value.Window/value.MaxGap+1) * 2
	}
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var cfg ch.Config
	if sharded {
		root, parts, err := ch.SplitConfig(t.Context(), raw)
		if err != nil || len(parts) < 2 {
			t.Fatal("expected multiple tag shards", len(parts), err)
		}
		t.Logf("inventory contains %d tag shards", len(parts))
		cfg, err = ch.LoadConfigWithShards(t.Context(), root, dsn(t, "rfreader"), func(_ context.Context, name string) ([]byte, error) { return parts[name], nil })
		if err != nil {
			t.Fatal(err)
		}
	} else {
		cfg, err = ch.LoadConfig(raw, dsn(t, "rfreader"))
		if err != nil {
			t.Fatal(err)
		}
	}
	return cfg
}

func TestLiveShards(t *testing.T)    { verifyPositions(t, samplePositions) }
func TestLiveFullScale(t *testing.T) { verifyPositions(t, fullPositions) }

func verifyPositions(t *testing.T, tagCount int) {
	t.Helper()
	cfg := inventory(t, true, tagCount)
	got, err := collect(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Complete || len(got.Missing) != 0 || len(got.Metrics) != tagCount {
		t.Fatalf("complete=%t missing=%d metrics=%d", got.Complete, len(got.Missing), len(got.Metrics))
	}
	type position struct{ chain, target string }
	expected := make(map[position]int, tagCount)
	for i := range tagCount {
		expected[position{"chain-" + strconv.Itoa(i/3), "disk-" + strconv.Itoa(i%12288)}] = i
	}
	for _, row := range got.Metrics {
		key := position{row.ChainID, row.TargetID}
		n, ok := expected[key]
		read := float64(n%7 + 1)
		if !ok || !row.ClickHouseCounter() || !row.Quality.Complete || row.ReadBPS == nil || row.WriteBPS == nil || *row.ReadBPS != read || *row.WriteBPS != 2*read || !row.WindowStart.Equal(end().Add(-cfg.Window)) || !row.WindowEnd.Equal(end()) {
			t.Fatalf("unexpected counter rate or binding %v", row)
		}
		delete(expected, key)
	}
	if len(expected) != 0 {
		t.Fatal("missing positions", len(expected))
	}
	t.Logf("verified %d distinct chain/target positions", len(got.Metrics))
}

func TestLiveLegacy(t *testing.T) {
	inline, err := collect(t, inventory(t, false, samplePositions))
	if err != nil {
		t.Fatal(err)
	}
	sharded, err := collect(t, inventory(t, true, samplePositions))
	if err != nil {
		t.Fatal(err)
	}
	if !inline.Complete || len(inline.Metrics) != samplePositions || !reflect.DeepEqual(inline, sharded) {
		t.Fatal("legacy and sharded captures differ")
	}
}

func TestLiveGaps(t *testing.T) {
	cfg, err := ch.LoadConfig([]byte(`{"readMetric":"reads","writeMetric":"writes","window":60000000000,"maxGap":10000000000,"targetAliases":{"gap":"gap","duplicate":"duplicate","reset":"reset","missing-write":"missing-write","absent":"absent","zero":"zero","quote'tag":"quoted","instance-a":"sum","instance-b":"sum"}}`), dsn(t, "rfreader"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"lost-instance-write", "lost-instance", "missing-first", "missing-last", "burst"} {
		cfg.TargetAliases[tag] = tag
	}
	cfg.ExpectedInstanceHashes = make(map[string][]string)
	for tag := range cfg.TargetAliases {
		cfg.ExpectedInstanceHashes[tag] = instances("one")
	}
	for _, tag := range []string{"instance-a", "lost-instance-write", "lost-instance"} {
		cfg.ExpectedInstanceHashes[tag] = instances("one", "two")
	}
	if os.Getenv("RF_COUNTERS_LAYOUT") == ch.QueryUpstream {
		cfg.QueryMode, cfg.MaxRows, cfg.MaxTotalRows = ch.QueryUpstream, 0, 1_000_000
	}
	got, err := collect(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got.Complete || len(got.Metrics) != 13 || len(got.Missing) != 16 || len(got.Paths) != 1 || got.Paths[0].State != "Degraded" {
		t.Fatalf("unexpected partial result: metrics=%d missing=%d", len(got.Metrics), len(got.Missing))
	}
	expected := map[string]bool{
		"gap": true, "duplicate": true, "reset": true, "absent": true, "missing-write": true, "lost-instance-write": true, "lost-instance": true, "missing-first": true, "missing-last": true,
	}
	gaps := make(map[[2]string]bool, 16)
	for target := range expected {
		gaps[[2]string{target, "writes"}] = true
		if target != "missing-write" && target != "lost-instance-write" {
			gaps[[2]string{target, "reads"}] = true
		}
	}
	for _, m := range got.Missing {
		key := [2]string{m.Resource, m.Field}
		if !gaps[key] || m.Source != "clickhouse" || !m.ObservedAt.Equal(end()) || (m.Resource == "absent") != (m.Reason == model.MissingTagReason) {
			t.Fatalf("unexpected missing evidence %v", m)
		}
		delete(gaps, key)
	}
	if len(gaps) != 0 {
		t.Fatal("unreported missing streams", gaps)
	}
	valid := map[string]float64{"zero": 0, "quoted": 1, "sum": 3, "burst": 30}
	for _, row := range got.Metrics {
		if rate, ok := valid[row.TargetID]; ok {
			if !row.Quality.Complete || row.ReadBPS == nil || row.WriteBPS == nil || *row.ReadBPS != rate || *row.WriteBPS != 2*rate {
				t.Fatalf("invalid measured rate for %s", row.TargetID)
			}
			delete(valid, row.TargetID)
		} else if !expected[row.TargetID] || row.ReadBPS != nil || row.WriteBPS != nil || row.Quality.Complete {
			t.Fatalf("unexpected or complete scope %s", row.TargetID)
		} else {
			delete(expected, row.TargetID)
		}
	}
	if len(valid)+len(expected) != 0 {
		t.Fatal("lost metric scopes")
	}
}

func TestLiveRefusal(t *testing.T) {
	base := inventory(t, true, samplePositions)
	for _, mode := range []string{"read-budget", "result-budget", "forbidden", "authentication"} {
		t.Run(mode, func(t *testing.T) {
			cfg := base
			switch mode {
			case "read-budget":
				cfg.MaxReadRows = 11
			case "result-budget":
				cfg.MaxReadRows = 5_500_000
				cfg.MaxTotalRows = 11
			case "forbidden":
				cfg.DSN = dsn(t, "rfdenied")
			case "authentication":
				cfg.DSN = dsn(t, "rfunknown")
			}
			got, err := collect(t, cfg)
			var exc *driver.Exception
			if !errors.As(err, &exc) || got.Complete || len(got.Metrics) > 0 {
				t.Fatalf("expected server exception and no partial publication, error %v", err)
			}
			if mode == "read-budget" && exc.Code != 158 || mode == "result-budget" && exc.Code != 396 || mode == "forbidden" && exc.Code != 497 || mode == "authentication" && exc.Code != 516 {
				t.Fatalf("unexpected ClickHouse code %d", exc.Code)
			}
			t.Logf("ClickHouse code %d, no metrics published", exc.Code)
		})
	}
}
