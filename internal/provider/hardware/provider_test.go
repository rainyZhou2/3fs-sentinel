package hardware

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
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
