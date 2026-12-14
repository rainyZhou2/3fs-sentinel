package retention

import (
	"errors"
	"math/bits"
	"time"
)

const (
	Period       = 15 * time.Minute
	SweepTimeout = time.Minute
)

type Budget struct {
	WindowCaptures     uint64 `json:"windowCaptures"`
	WindowSectionBytes uint64 `json:"windowSectionBytes"`
	WindowBytes        uint64 `json:"windowBytes"`
	ExtraCaptures      uint64 `json:"extraCaptures"`
	ReserveBytes       uint64 `json:"reserveBytes"`
	RequiredFreeBytes  uint64 `json:"requiredFreeBytes"`
	AvailableBytes     uint64 `json:"availableBytes"`
	ShortfallBytes     uint64 `json:"shortfallBytes"`
}

func ValidateDurations(interval, ttl time.Duration) error {
	if interval < 10*time.Second || interval > time.Hour || ttl < time.Hour {
		return errors.New("expected interval 10s..1h and retention >=1h")
	}
	return nil
}

// Free space already excludes existing objects, even when pinned. Do not
// debit those bytes again or grant credit for a future deletion.
func Estimate(sections, manifest, available, reserve uint64, interval, ttl time.Duration) (Budget, error) {
	if err := ValidateDurations(interval, ttl); err != nil {
		return Budget{}, err
	}
	if sections == 0 || manifest == 0 {
		return Budget{}, errors.New("expected nonempty snapshot")
	}
	over := errors.New("capacity estimate overflow")
	count := func(d time.Duration) uint64 { return uint64((d-1)/interval) + 1 }
	// Allow one sweep period, its time budget and one concurrent publication.
	b := Budget{WindowCaptures: count(ttl), ExtraCaptures: count(Period+SweepTimeout) + 1, ReserveBytes: reserve, AvailableBytes: available}
	size, carry := bits.Add64(sections, manifest, 0)
	if carry != 0 {
		return Budget{}, over
	}
	hi, gross := bits.Mul64(size, b.WindowCaptures+b.ExtraCaptures)
	if hi != 0 {
		return Budget{}, over
	}
	b.RequiredFreeBytes, carry = bits.Add64(gross, reserve, 0)
	if carry != 0 {
		return Budget{}, over
	}
	b.WindowSectionBytes = sections * b.WindowCaptures
	b.WindowBytes = size * b.WindowCaptures
	if available < b.RequiredFreeBytes {
		b.ShortfallBytes = b.RequiredFreeBytes - available
	}
	return b, nil
}
