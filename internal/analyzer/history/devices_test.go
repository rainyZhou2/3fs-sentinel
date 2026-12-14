package history_test

import (
	"github.com/3fsrf/3fs-reliability-fabric/internal/analyzer/history"
	"testing"
)

func TestDeviceDifferenceAndAmbiguity(t *testing.T) {
	a, b := observed(0, 1), observed(30, 1)
	for i := range a.Targets {
		slot := int64(i)
		a.Targets[i].DiskIndex = &slot
		b.Targets[i].DiskIndex = &slot
	}
	b.Targets[0].PhysicalDevice = "replacement"
	b.Targets[2].PhysicalDevice = b.Targets[1].PhysicalDevice
	frames := query(t, history.Options{Limit: 2}, a, b)
	row := frames[1]
	if frames[0].DeviceDifferenceCount != 0 || row.DeviceDifferenceCount != 3 || len(row.DeviceDifferences) != 2 || row.DeviceDifferences[0].Reason != "DeviceIdentityChanged" || row.DeviceDifferences[1].Reason != "AmbiguousDevicePath" || row.Delta != nil {
		t.Fatal(row)
	}
	if x := query(t, history.Options{Offset: 2, Limit: 1}, a, b)[1].DeviceDifferences; len(x) != 1 || x[0].Target != "c" {
		t.Fatal(x)
	}
}
