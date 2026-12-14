package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	startFile  = "1799998200.json"
	endFile    = "1800000000.json"
	budgetFile = "1800000000.budget.json"
)

func meterFixture(t *testing.T) config {
	t.Helper()
	raw, err := os.ReadFile("../../deploy/collector/meter.json")
	if err != nil {
		t.Fatal(err)
	}
	var cfg config
	if err := decode(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg.Meter.Directory = dir
	installSamples(t, dir, observed)
	return cfg
}

func installSamples(t *testing.T, dir string, end time.Time) {
	t.Helper()
	for _, name := range []string{startFile, endFile, budgetFile} {
		raw, err := os.ReadFile("../../deploy/collector/meter-samples/" + name)
		if err != nil {
			t.Fatal(err)
		}
		value := string(raw)
		for _, delta := range []time.Duration{-time.Hour, -30 * time.Minute, 0, 30 * time.Second, time.Hour} {
			value = strings.ReplaceAll(value, observed.Add(delta).Format(time.RFC3339), end.Add(delta).Format(time.RFC3339))
		}
		ts := end
		if name == startFile {
			ts = end.Add(-30 * time.Minute)
		}
		out := strconv.FormatInt(ts.Unix(), 10) + name[strings.IndexByte(name, '.'):]
		write(t, dir, out, value)
	}
}

func TestMeterConfig(t *testing.T) {
	c := meterFixture(t)
	for _, change := range []func(*config){
		func(c *config) { c.Meter.Directory = "relative" },
		func(c *config) { c.Meter.Directory = "/" },
		func(c *config) { c.Meter.Alignment = 0 },
		func(c *config) { c.Meter.Alignment = 1801 },
		func(c *config) { c.Meter.Window = 86401 },
		func(c *config) { c.Meter.MaxCapacityAge = 0 },
		func(c *config) { c.Node = &nodeConfig{} },
		func(c *config) { c.Aggregate = &aggregateConfig{} },
	} {
		bad, m := c, *c.Meter
		bad.Meter = &m
		change(&bad)
		if err := bad.validate(); err == nil {
			t.Fatal("invalid meter role accepted")
		}
	}
}

func TestMeterProducesConsumerContract(t *testing.T) {
	c := meterFixture(t)
	m := meter{cfg: *c.Meter, age: time.Minute, cluster: c.Cluster}
	var expected counterReport
	if err := decode([]byte(recoveryFixture(t)), &expected); err != nil {
		t.Fatal(err)
	}
	for _, reader := range []*meter{&m, &m, {cfg: *c.Meter, age: time.Minute, cluster: c.Cluster}} {
		got, err := reader.collect(t.Context(), observed.Add(11*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		var actual counterReport
		if err := decode(got.data, &actual); err != nil || !reflect.DeepEqual(actual, expected) {
			t.Fatal(err, string(got.data))
		}
		if !got.usable(observed.Add(29*time.Second), m.age) || got.usable(observed.Add(30*time.Second), m.age) {
			t.Fatal("ignored earliest capacity deadline")
		}
	}
	raw, err := os.ReadFile(c.Meter.Directory + "/" + endFile)
	if err != nil {
		t.Fatal(err)
	}
	write(t, c.Meter.Directory, endFile, strings.Replace(string(raw), "54010", "54011", 1))
	if _, err := m.collect(t.Context(), observed); err == nil {
		t.Fatal("conflicting same-window report published")
	}
	installSamples(t, c.Meter.Directory, observed.Add(-time.Minute))
	if _, err := m.collect(t.Context(), observed.Add(-time.Minute)); err == nil {
		t.Fatal("out-of-order window accepted")
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if _, err := m.collect(ctx, observed); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled collect", err)
	}
}

func TestMeterUnixAlignmentAndNoFallback(t *testing.T) {
	c := meterFixture(t)
	c.Meter.Alignment = 7
	now := observed.Add(67 * time.Second)
	end := time.Unix(now.Unix()-now.Unix()%7, 0).UTC()
	installSamples(t, c.Meter.Directory, end)
	m := meter{cfg: *c.Meter, age: time.Minute, cluster: c.Cluster}
	got, err := m.collect(t.Context(), now)
	if err != nil || !got.oldest.Equal(end) || !got.usable(now, m.age) || got.usable(end.Add(7*time.Second), m.age) {
		t.Fatal(err, got.oldest, got.windowUntil)
	}
	if _, err := m.collect(t.Context(), end.Add(7*time.Second)); err == nil {
		t.Fatal("old sample reused at next boundary")
	}
}

func TestMeterIdleWithoutProductionTotals(t *testing.T) {
	c := meterFixture(t)
	m := meter{cfg: *c.Meter, age: time.Minute, cluster: c.Cluster}
	dir := c.Meter.Directory
	replace := func(name string, dst any, update func()) {
		t.Helper()
		raw, err := os.ReadFile(dir + "/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if err := decode(raw, dst); err != nil {
			t.Fatal(err)
		}
		update()
		raw, err = json.Marshal(dst)
		if err != nil {
			t.Fatal(err)
		}
		write(t, dir, name, string(raw))
	}
	for _, name := range []string{startFile, endFile} {
		var s meterSample
		replace(name, &s, func() {
			s.Paths = s.Paths[:0]
			for i := range s.Targets {
				s.Targets[i].Read, s.Targets[i].Write = nil, nil
			}
			if name == startFile {
				s.Targets[0], s.Targets[1] = s.Targets[1], s.Targets[0]
			}
		})
	}
	var b meterBudget
	replace(budgetFile, &b, func() {
		b.Progress = b.Progress[:0]
		b.Paths = b.Paths[:0]
	})
	out, err := m.collect(t.Context(), observed)
	if err != nil {
		t.Fatal(err)
	}
	var input counterReport
	if err := decode(out.data, &input); err != nil || input.Progress == nil || len(input.Progress) != 0 || input.Paths == nil ||
		len(input.Targets) != 2 || input.Targets[0].ID != "101" || input.Targets[0].Read != nil || input.Targets[1].Write != nil {
		t.Fatal(err, string(out.data))
	}
	for _, name := range []string{startFile, endFile, budgetFile} {
		raw, err := os.ReadFile(dir + "/" + name)
		if err != nil {
			t.Fatal(err)
		}
		write(t, dir, name, strings.Replace(string(raw), "layout-17", "layout-18", 1))
	}
	if _, err := m.collect(t.Context(), observed); err == nil {
		t.Fatal("source revision changed for the same window")
	}
}

func TestMeterRejectsIncompleteOrConflictingSamples(t *testing.T) {
	for _, tc := range []struct{ name, file, old, new string }{
		{"wrong cluster", startFile, "lab", "other"},
		{"changed scope", endFile, "layout-17", "layout-18"},
		{"changed budget scope", budgetFile, "layout-17", "layout-18"},
		{"misaligned", endFile, "08:00:00", "08:00:01"},
		{"wrong schema", startFile, "meter-v1", "v1"},
		{"unexpected field", endFile, `"clusterId":`, `"extra":1,"clusterId":`},
		{"duplicate field", endFile, `"epoch":`, `"epoch":"a","epoch":`},
		{"reset", startFile, "net1", "net2"},
		{"restart", endFile, "dst1", "dst2"},
		{"overflow", endFile, "18446744073709551615", "18446744073709551616"},
		{"decreased target", endFile, "54010", "9"},
		{"missing count", startFile, `"backgroundWriteBytes": 2`, `"backgroundWriteBytes": null`},
		{"unpaired traffic", endFile, `"writeBytes": 3`, `"writeBytes": null`},
		{"duplicate target", startFile, `"id": "101"`, `"id": "102"`},
		{"moved path", budgetFile, `"id": "p"`, `"id": "new"`},
		{"missing endpoint", budgetFile, `"102"`, `"999"`},
		{"expired", budgetFile, "08:00:30", "08:00:00"},
		{"bad capacity", budgetFile, `"safeReadBps": 100`, `"safeReadBps": -1`},
		{"bad progress", budgetFile, `"chainVersion": "6"`, `"chainVersion": "06"`},
		{"inconsistent pin", budgetFile, `"clusterId":`, `"topologyFingerprint":"broken","clusterId":`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := meterFixture(t)
			raw, err := os.ReadFile(c.Meter.Directory + "/" + tc.file)
			if err != nil || !bytes.Contains(raw, []byte(tc.old)) {
				t.Fatal(err, tc)
			}
			write(t, c.Meter.Directory, tc.file, strings.Replace(string(raw), tc.old, tc.new, 1))
			m := meter{cfg: *c.Meter, age: time.Minute, cluster: c.Cluster}
			if out, err := m.collect(t.Context(), observed); err == nil || len(out.data) != 0 {
				t.Fatalf("unsafe sample published: %s", out.data)
			}
		})
	}
}

func TestMeterInputPermissions(t *testing.T) {
	c := meterFixture(t)
	dir := c.Meter.Directory
	m := meter{cfg: *c.Meter, age: time.Minute, cluster: c.Cluster}
	path := dir + "/" + endFile
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	reject := func() {
		t.Helper()
		if _, err := m.collect(t.Context(), observed); err == nil {
			t.Fatal("unsafe input accepted")
		}
	}
	must(os.Chmod(dir, 0770))
	reject()
	must(os.Chmod(dir, 0700))
	must(os.Chmod(path, 0660))
	reject()
	must(os.Chmod(path, 0600))
	must(os.Rename(path, path+".copy"))
	reject()
	must(os.Symlink(path+".copy", path))
	reject()
}
