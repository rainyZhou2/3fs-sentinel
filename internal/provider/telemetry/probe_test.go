package telemetry

import (
	"strings"
	"testing"
	"time"
)

func TestIndependentProbeAndDeviceBinding(t *testing.T) {
	const input = `{"version":"v1","clusterId":"lab","observedAt":"2027-01-15T08:00:00Z","nodes":[{"id":"1","rack":"r1"}],"devices":[{"id":"port","kind":"RDMA","nodeId":"1","healthy":true}],"dataPathHealthy":true,"readProbe":{"observedAt":"2027-01-15T07:59:59Z","healthy":false,"mode":"direct"}}`
	now := time.Unix(1800000000, 0).UTC()
	f, err := decode(strings.NewReader(input), "lab", now)
	if err != nil || len(f.Paths) != 3 || f.Paths[0].State != "Degraded" || !f.ObservedAt.Equal(now.Add(-time.Second)) {
		t.Fatalf("stale or degraded probe not applied: %v %+v", err, f)
	}
	paths := map[string]string{}
	for _, p := range f.Paths {
		paths[p.Path] = p.Detail
		if p.Path == "ReadProbe" && (p.State != "Degraded" || p.Quality.Source != "telemetry" || !p.Quality.Complete || !p.ObservedAt.Equal(f.ObservedAt) || !p.Quality.ObservedAt.Equal(p.ObservedAt)) {
			t.Fatal(p)
		}
	}
	if paths["ReadProbe"] != `{"mode":"direct"}` || !strings.Contains(paths["RDMA/port"], `"nodeId":"1"`) {
		t.Fatal(paths)
	}
	for _, bad := range []string{
		strings.Replace(input, `"nodeId":"1"`, `"nodeId":"2"`, 1),
		strings.Replace(input, `"direct"`, `"cached"`, 1),
		strings.Replace(input, `false`, `null`, 1),
		strings.Replace(input, "07:59:59", "08:00:01", 1),
	} {
		if _, err := decode(strings.NewReader(bad), "lab", now); err == nil {
			t.Fatal("accepted invalid probe", bad)
		}
	}
}

func TestIndependentDeviceObservation(t *testing.T) {
	const body = `{"version":"v1","clusterId":"lab","observedAt":"2027-01-15T08:00:00Z","nodes":[{"id":"n","rack":"r"}],"devices":[{"nodeId":"n","kind":"NVMe","id":"ssd","healthy":true,"observedAt":"2027-01-15T07:59:40Z"}]}`
	now := time.Unix(1800000000, 0).UTC()
	f, err := decode(strings.NewReader(body), "lab", now)
	if err != nil {
		t.Fatal(err)
	}
	at := now.Add(-20 * time.Second)
	if !f.ObservedAt.Equal(at) || !f.Paths[1].ObservedAt.Equal(at) || !f.Paths[1].Quality.ObservedAt.Equal(at) {
		t.Fatal("age extended by progress timestamp", f)
	}
	if _, err := decode(strings.NewReader(strings.Replace(body, "07:59:40", "08:00:01", 1)), "lab", now); err == nil {
		t.Fatal("future device observation")
	}
}
