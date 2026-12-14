package collector

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/provider/telemetry"
)

var observed = time.Unix(1800000000, 0).UTC()

func write(t *testing.T, root, path, value string) {
	t.Helper()
	p := filepath.Join(root, path)
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(value+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
}

func sysFixture(t *testing.T) (string, nodeConfig) {
	t.Helper()
	root := t.TempDir()
	write(t, root, "block/nvme0n1/wwid", "eui.test")
	write(t, root, "block/nvme0n1/device/state", "live")
	write(t, root, "block/nvme0n1/ro", "0")
	write(t, root, "block/nvme0n1/stat", "1 1 100 1 1 1 100 1 1 1 1")
	const rdma = "class/infiniband/mlx5_0/"
	write(t, root, rdma+"node_guid", "0000:0000:0000:0001")
	write(t, root, rdma+"ports/1/state", "4: ACTIVE")
	for _, name := range []string{"port_xmit_data", "port_rcv_data", "port_rcv_errors"} {
		write(t, root, rdma+"ports/1/counters/"+name, "10")
	}
	digest := func(v string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(v))) }
	n := nodeConfig{Node: telemetry.NodeMapping{ID: "1", Rack: "r1", NetworkDomain: "fabric"}, Devices: []deviceConfig{
		{ID: "ssd1", Kind: "NVMe", Name: "nvme0n1", DiskIndex: new(int64), Identity: digest("eui.test")},
		{ID: "hca1", Kind: "RDMA", Name: "mlx5_0", Port: 1, Identity: digest("0000:0000:0000:0001")},
	}}
	return root, n
}

func TestLinux(t *testing.T) {
	root, n := sysFixture(t)
	s := sampler{root: root, node: n, cluster: "lab", maxAge: time.Minute}
	first, err := s.read(t.Context(), observed)
	if err != nil || len(first.Devices) != 2 || first.Devices[0].Throughput != nil || !*first.Devices[1].Healthy {
		t.Fatalf("%+v %v", first, err)
	}
	write(t, root, "block/nvme0n1/stat", "1 1 110 1 1 1 110 1 1 1 1")
	write(t, root, "block/nvme0n1/ro", "1")
	write(t, root, "class/infiniband/mlx5_0/ports/1/counters/port_xmit_data", "20")
	write(t, root, "class/infiniband/mlx5_0/ports/1/counters/port_rcv_errors", "12")
	next, err := s.read(t.Context(), observed.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if *next.Devices[0].Throughput != 5120 || *next.Devices[0].Healthy || *next.Devices[1].Throughput != 20 || *next.Devices[1].Errors != 1 {
		t.Fatal(next)
	}
	write(t, root, "block/nvme0n1/stat", "1 1 1 1 1 1 2000 1 1 1 1")
	reset, err := s.read(t.Context(), observed.Add(4*time.Second))
	if err != nil || reset.Devices[0].Throughput != nil {
		t.Fatal(reset, err)
	}
	for path, bad := range map[string]string{"block/nvme0n1/wwid": "other", "block/nvme0n1/device/state": "bogus", "block/nvme0n1/stat": "1 2", "class/infiniband/mlx5_0/ports/1/counters/port_rcv_data": "-1", "class/infiniband/mlx5_0/ports/1/state": "bad"} {
		dir, cfg := sysFixture(t)
		write(t, dir, path, bad)
		if _, err := (&sampler{root: dir, node: cfg}).read(t.Context(), observed); err == nil {
			t.Error(path)
		}
	}
}

const progress = `{"version":"v1","clusterId":"lab","observedAt":"2027-01-15T08:00:00Z","recoveryProgress":[{"id":"job","chainId":"9","chainVersion":"6","sourceTargetId":"101","destinationTargetId":"102","networkPathId":"p","totalBytes":18446744073709551615,"completedBytes":18446744073709551605}],"recoveryPaths":[{"id":"p","targetIds":["101","102"],"windowStart":"2027-01-15T07:30:00Z","windowEnd":"2027-01-15T08:00:00Z","productionBps":20,"safeCapacityBps":100}]}`

func adminData() model.Fragment {
	return model.Fragment{Complete: true, Capabilities: model.CapabilitySet{TopologyFingerprint: "sha256:" + strings.Repeat("1", 64)}, ObservedAt: observed, Nodes: []model.ServiceNode{{ID: "1", Role: "STORAGE"}, {ID: "2", Role: "STORAGE"}},
		Targets: []model.Target{{ID: "101", NodeID: "1", State: model.Serving, DiskIndex: new(int64)}, {ID: "102", NodeID: "2", State: model.Syncing, DiskIndex: new(int64)}},
		Chains:  []model.Chain{{ID: "9", Version: "6", OrderedTargetIDs: []string{"101", "102"}}}}
}

func TestMeasuredRecovery(t *testing.T) {
	root, n := sysFixture(t)
	node, err := (&sampler{root: root, node: n, cluster: "lab"}).read(t.Context(), observed)
	if err != nil {
		t.Fatal(err)
	}
	merge := func(a model.Fragment, source string) (publication, error) {
		return new(progressHistory).combine("lab", a, []nodeReport{node}, observations{file: []byte(source)}, observed.Add(time.Second), time.Minute)
	}
	withoutPin := adminData()
	withoutPin.Capabilities.TopologyFingerprint = ""
	if _, err := merge(withoutPin, progress); err == nil {
		t.Fatal("missing admin fingerprint accepted")
	}
	out, err := merge(adminData(), progress)
	if err != nil {
		t.Fatal(err)
	}
	var report telemetry.Report
	if err = json.Unmarshal(out.data, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Targets) != 1 || report.Targets[0].ID != "101" || report.Targets[0].Device != "ssd1" || report.DataPathHealthy != nil || len(report.Progress) != 1 || bytes.Contains(out.data, []byte("eui.test")) {
		t.Fatalf("%s", out.data)
	}
	if _, f, err := report.Encode(observed); err != nil || f.Capabilities.TopologyFingerprint != adminData().Capabilities.TopologyFingerprint || *f.Recoveries[0].PendingSyncBytes != 10 {
		t.Fatal(f, err)
	}
	for _, bad := range []string{strings.Replace(progress, "lab", "other", 1), strings.Replace(progress, "2027", "2028", 1), strings.Replace(progress, "2027", "2026", 1), strings.Replace(progress, `"6"`, `"3"`, 1), strings.Replace(progress, `"101"`, `"404"`, 1), strings.Replace(progress, "v1", "v2", 1), strings.Replace(progress, "totalBytes", "extra", 1), strings.Replace(progress, "18446744073709551615", "1", 1), strings.Replace(progress, `"v1"`, `"v1","version":"v1"`, 1)} {
		if _, err := merge(adminData(), bad); err == nil {
			t.Error("accepted", bad)
		}
	}
	for _, change := range []func(*model.Fragment){
		func(a *model.Fragment) { a.Complete = false },
		func(a *model.Fragment) { a.Targets[0].DiskIndex = nil },
		func(a *model.Fragment) { a.Targets[1].State = model.Serving },
		func(a *model.Fragment) { a.Chains[0].OrderedTargetIDs = []string{"102"} },
	} {
		a := adminData()
		change(&a)
		if _, err := merge(a, progress); err == nil {
			t.Error("accepted inconsistent topology")
		}
	}
	out, err = merge(adminData(), "")
	if err != nil || bytes.Contains(out.data, []byte("recoveryProgress")) {
		t.Fatal(out, err)
	}
}

func TestProgressReordering(t *testing.T) {
	base := recoveryFeed{}
	if err := decode([]byte(progress), &base); err != nil {
		t.Fatal(err)
	}
	var history progressHistory
	if err := history.accept(base); err != nil {
		t.Fatal(err)
	}
	if err := history.accept(base); err != nil {
		t.Fatal("identical poll", err)
	}
	for _, change := range []func(*recoveryFeed){
		func(f *recoveryFeed) { f.Observed = f.Observed.Add(-time.Second) },
		func(f *recoveryFeed) { *f.Progress[0].Completed++ },
		func(f *recoveryFeed) { f.Observed = f.Observed.Add(time.Second); *f.Progress[0].Completed-- },
		func(f *recoveryFeed) { f.Observed = f.Observed.Add(time.Second); f.Progress[0].ChainVersion = "7" },
	} {
		var next recoveryFeed
		if err := decode([]byte(progress), &next); err != nil {
			t.Fatal(err)
		}
		change(&next)
		if err := history.accept(next); err == nil {
			t.Error("accepted reordered or conflicting progress")
		}
	}
	base.Progress[0].ID = "restarted"
	base.Observed = base.Observed.Add(time.Second)
	*base.Progress[0].Completed = 0
	if err := history.accept(base); err != nil {
		t.Fatal("new job", err)
	}
}

func TestExplicitDataPathProbe(t *testing.T) {
	root, n := sysFixture(t)
	node, err := (&sampler{root: root, node: n, cluster: "lab"}).read(t.Context(), observed)
	if err != nil {
		t.Fatal(err)
	}
	const healthy = `{"version":"v1","clusterId":"lab","observedAt":"2027-01-15T08:00:00Z","recoveryProgress":[],"dataPathHealthy":true}`
	for _, tc := range []struct {
		feed     string
		deviceOK bool
		state    string
	}{
		{healthy, true, "Healthy"},
		{healthy, false, "Degraded"},
		{strings.Replace(healthy, "true", "false", 1), true, "Degraded"},
		{strings.Replace(healthy, `,"dataPathHealthy":true`, "", 1), true, "Unknown"},
		{strings.Replace(healthy, "2027", "2026", 1), true, ""},
		{strings.Replace(healthy, "lab", "other", 1), true, ""},
		{strings.Replace(healthy, "true", `"healthy"`, 1), true, ""},
	} {
		node.Devices[0].Healthy = &tc.deviceOK
		out, err := new(progressHistory).combine("lab", adminData(), []nodeReport{node}, observations{file: []byte(tc.feed)}, observed, time.Minute)
		if tc.state == "" {
			if err == nil {
				t.Fatal("untrusted probe", tc.feed)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		var v telemetry.Report
		if err := decode(out.data, &v); err != nil {
			t.Fatal(err)
		}
		_, f, err := v.Encode(observed)
		if err != nil || f.Paths[0].State != tc.state || !tc.deviceOK && v.DataPathHealthy != nil && *v.DataPathHealthy {
			t.Fatal("wrong data path", tc.state, f.Paths, err)
		}
	}
}
