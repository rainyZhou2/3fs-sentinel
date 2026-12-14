package telemetry

import (
	"strings"
	"testing"
	"time"
)

const progressReport = `{"version":"v1","clusterId":"lab","observedAt":"2027-01-15T08:00:00Z",
"recoveryProgress":[{"id":"job","chainId":"0","chainVersion":"1","sourceTargetId":"a","destinationTargetId":"b","networkPathId":"p","totalBytes":18446744073709551615,"completedBytes":18446744073709551605}],
"recoveryPaths":[{"id":"p","targetIds":["a","b"],"windowStart":"2027-01-15T07:30:00Z","windowEnd":"2027-01-15T08:00:00Z","productionBps":20,"safeCapacityBps":100}]}`

func TestProgressDiscovery(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	for _, tc := range []struct {
		from, to        string
		valid, complete bool
	}{
		{"job", "job", true, true},
		{"18446744073709551605", "18446744073709551615", true, true},
		{"18446744073709551605", "null", true, false},
		{"18446744073709551615", "123", false, false},
		{"\"networkPathId\":\"p\"", "\"networkPathId\":\"q\"", true, false},
		{"[\"a\",\"b\"]", "[\"x\",\"b\"]", false, false},
		{"08:00:00Z\",\"production", "08:00:01Z\",\"production", false, false},
		{"\"productionBps\":20", "\"productionBps\":-1", false, false},
		{"\"chainVersion\":\"1\"", "\"chainVersion\":\"01\"", false, false},
	} {
		f, err := decode(strings.NewReader(strings.Replace(progressReport, tc.from, tc.to, 1)), "lab", now)
		if (err == nil) != tc.valid {
			t.Errorf("%s -> %s: %v", tc.from, tc.to, err)
			continue
		}
		if err != nil {
			continue
		}
		if f.Complete != tc.complete || len(f.Recoveries) != 1 || !f.Complete && len(f.Missing) == 0 {
			t.Fatal(f)
		}
		task := f.Recoveries[0]
		if tc.complete {
			want := uint64(10)
			if tc.to == "18446744073709551615" {
				want = 0
			}
			if task.PendingSyncBytes == nil || *task.PendingSyncBytes != want || !task.NetworkCapacityBPS.Known || task.NetworkCapacityBPS.Lower != 100 || *task.NetworkProductionBPS != 20 {
				t.Fatal(task)
			}
		} else if task.PendingSyncBytes != nil && task.NetworkCapacityBPS.Known {
			t.Fatal("unknown progress became known")
		}
	}
}
