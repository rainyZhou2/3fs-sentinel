package foundationdb

import (
	"strings"
	"testing"
	"time"
)

func TestStatus(t *testing.T) {
	for in, want := range map[string]string{
		`{"client":{"database_status":{"available":true,"healthy":true}},"cluster":{"processes":{"private":{"version":"7.3.1"}},"latency_probe":{"read_seconds":0.04}}}`: "Healthy",
		`{"cluster":{"database_available":false}}`:                          "Degraded",
		`{"client":{"database_status":{"available":true,"healthy":false}}}`: "Degraded",
		`{"cluster":{"database_available":true,"degraded_processes":2}}`:    "Degraded",
		`{"cluster":{"database_available":true}}`:                           "Unknown",
		`{}`: "Unknown"} {
		f, err := parseStatus([]byte(in), time.Now().UTC())
		if err != nil || f.Paths[0].State != want || strings.Contains(f.Paths[0].Detail, "private") || f.Complete != (want != "Unknown") {
			t.Errorf("%s: %v %+v", in, err, f)
		}
	}
}
