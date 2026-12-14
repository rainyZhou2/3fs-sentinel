package telemetry

import (
	"strings"
	"testing"
	"time"
)

func TestLiveTelemetry(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	data := `{"version":"v1","clusterId":"lab","observedAt":"2027-01-15T08:00:00Z","devices":[{"id":"ssd1","kind":"NVMe","healthy":true,"latencyP99Ms":0.3},{"id":"port1","kind":"RDMA","healthy":false,"retransmitsPerSecond":2}],"workloads":[{"id":"step","kind":"Checkpoint","windowStart":"2027-01-15T07:59:00Z","windowEnd":"2027-01-15T08:00:00Z","sloBreached":true}]}`
	f, err := decode(strings.NewReader(data), "lab", now)
	if err != nil || len(f.Workloads) != 1 || len(f.Paths) != 3 || f.Paths[0].State != "Degraded" {
		t.Fatalf("%v %+v", err, f)
	}
	for _, invalid := range []string{data + data, strings.Replace(data, "lab", "foreign", 1), strings.Replace(data, "0.3", "-1", 1), strings.Replace(data, "true", "null", 1), strings.Replace(data, "RDMA", "Other", 1)} {
		if _, err := decode(strings.NewReader(invalid), "lab", now); err == nil {
			t.Error("invalid response accepted")
		}
	}
}

func TestDeadlineCheckedAfterReadingTelemetry(t *testing.T) {
	end := time.Unix(1800000000, 0).UTC()
	data := `{"version":"v1","clusterId":"lab","observedAt":"2027-01-15T08:00:00Z","metrics":[{"targetId":"101","windowStart":"2027-01-15T07:30:00Z","windowEnd":"2027-01-15T08:00:00Z","aggregation":"counter_delta_per_second_sum","schemaVersion":"3fs-counters-v1","safeReadBps":1,"quality":{"observedAt":"2027-01-15T08:00:00Z","staleAfter":"2027-01-15T08:01:00Z","complete":true}}]}`
	if f, err := decode(strings.NewReader(data), "lab", end.Add(59*time.Second)); err != nil || !f.Complete {
		t.Fatal(err, f)
	}
	r := strings.NewReader(data)
	if f, err := decodeWithClock(r, "lab", func() time.Time {
		if r.Len() != 0 {
			t.Fatal("read clock before complete response")
		}
		return end.Add(time.Minute)
	}); err == nil || f.Complete {
		t.Fatal("expired in transit", f)
	}
}
