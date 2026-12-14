package hardware

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"strings"
	"sync"
	"testing"
)

func TestStrictTopology(t *testing.T) {
	for _, data := range []string{`{"observedAt":"2026-01-01T00:00:00Z","targets":[],"targets":[]}`, `{"observedAt":"2026-01-01T00:00:00Z"}{}`} {
		if _, err := Parse([]byte(data)); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
	p, err := Parse([]byte(`{"observedAt":"2026-01-01T00:00:00Z","targets":[{"id":"1","physicalDevice":"nvme1"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			_, err := p.Collect(t.Context(), model.CollectInput{})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if p.Config.Targets[0].Quality.Complete {
		t.Fatal("mutated configuration")
	}
}

func TestHardwareWindow(t *testing.T) {
	data := `{"observedAt":"2027-01-15T08:00:00Z","metrics":[{"targetId":"a","windowStart":"2027-01-15T07:30:00Z","windowEnd":"2027-01-15T07:59:59Z","safeReadBps":12,"aggregation":"sum","schemaVersion":"v1"}]}`
	p, err := Parse([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	f, err := p.Collect(t.Context(), model.CollectInput{})
	if err != nil || !f.Metrics[0].Quality.Complete || f.Metrics[0].Quality.Source != "hardware" || !f.ObservedAt.Equal(f.Metrics[0].WindowEnd) || p.Config.Metrics[0].Quality.Complete {
		t.Error("missing provenance or mutated configuration")
	}
	for _, bad := range []string{strings.Replace(data, "07:59:59", "08:00:01", 1), strings.Replace(data, "12", "-1", 1), strings.Replace(data, "sum", "", 1)} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Error("accepted invalid hardware window")
		}
	}
}

func TestHardwareDoesNotRefreshStaleObservation(t *testing.T) {
	p, err := Parse([]byte(`{"observedAt":"2027-01-15T08:00:00Z","metrics":[{"targetId":"a","windowStart":"2027-01-15T07:30:00Z","windowEnd":"2027-01-15T08:00:00Z","safeReadBps":100,"aggregation":"sum","schemaVersion":"v1","quality":{"observedAt":"2027-01-15T07:59:00Z","staleAfter":"2027-01-15T07:59:30Z","complete":true}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	f, err := p.Collect(t.Context(), model.CollectInput{})
	if err != nil || f.Complete || !f.ObservedAt.Equal(p.Config.Metrics[0].Quality.ObservedAt) || len(f.Missing) == 0 {
		t.Fatalf("expired source masked %+v %v", f, err)
	}
}
