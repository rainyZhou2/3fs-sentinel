package retention

import (
	"math"
	"testing"
	"time"
)

func TestRepresentativeCapacity(t *testing.T) {
	b, err := Estimate(185898079, 2048, 100<<30, 1000, 120*time.Second, 168*time.Hour)
	if err != nil || b.WindowCaptures != 5040 || b.WindowSectionBytes != 936926318160 || b.WindowBytes != 936926318160+2048*5040 || b.ExtraCaptures != 9 || b.RequiredFreeBytes != 938599400871+2048*5049+1000 || b.ShortfallBytes != b.RequiredFreeBytes-100<<30 {
		t.Fatalf("estimate=%+v err=%v", b, err)
	}
	b, err = Estimate(1, 1, 8, 0, time.Hour, time.Hour+1)
	if err != nil || b.WindowCaptures != 2 || b.ExtraCaptures != 2 || b.RequiredFreeBytes != 8 || b.ShortfallBytes != 0 {
		t.Fatal(b, err)
	}
}

func TestRejectAmbiguousOrOverflowingCapacity(t *testing.T) {
	for _, c := range []struct {
		s, m, reserve uint64
		interval, ttl time.Duration
	}{
		{0, 1, 1, time.Minute, time.Hour}, {1, 0, 1, time.Minute, time.Hour},
		{1, 1, 1, 0, time.Hour}, {1, 1, 1, time.Hour + 1, time.Hour}, {1, 1, 1, time.Minute, 0},
		{math.MaxUint64, 1, 1, time.Hour, time.Hour}, {math.MaxUint64 / 2, 1, 1, time.Hour, time.Hour},
		{1, 1, math.MaxUint64, time.Hour, time.Hour}, {1 << 40, 1, 1, 10 * time.Second, math.MaxInt64},
	} {
		if _, err := Estimate(c.s, c.m, 0, c.reserve, c.interval, c.ttl); err == nil {
			t.Errorf("accepted %+v", c)
		}
	}
}
