package calibration

import (
	"strings"
	"testing"
	"time"
)

func TestQualitySeriesIsolation(t *testing.T) {
	trial := func(n int) Trial {
		a, b := float64(n), 2*float64(n)
		return Trial{ID: time.Unix(int64(n), 0).UTC().String(), EventAt: time.Unix(int64(n), 0), Topology: "sha256:" + strings.Repeat("a", 64), PlacementHash: "sha256:" + strings.Repeat("b", 64), MeasurementHash: "sha256:" + strings.Repeat("c", 64), Config: "2", Comparison: Comparison{Models: []ModelError{{Model: "uniform", Compared: 2, Predicted: 2, MAE: &a}, {Model: "proportional", Compared: 2, Predicted: 2, MAE: &b}}}}
	}
	trials := []Trial{trial(7), trial(2), trial(3), trial(4), trial(5), trial(6), trial(1), trial(8)}
	trials[0].PrecommitVerified = true
	trials[2].Comparison.Limitations = []string{"missing"}
	trials[4].Blocked = true
	trials[5].Topology = ""
	trials[7].Config = "3"
	r := Report{Trials: trials}
	r.Summarize()
	if len(r.Quality) != 5 || r.Quality[0].Scored != 3 || r.Quality[0].Unscored != 1 || r.Quality[2].Unscored != 1 {
		t.Fatalf("unexpected groups %+v", r.Quality)
	}
	events := r.Quality[0].Events
	if events[1].Change["proportional"] != 2 || events[1].MAESpread == nil || *events[1].MAESpread != 2 || events[3].Change != nil || r.Trials[0].ID != trials[0].ID {
		t.Fatal(events)
	}
}
