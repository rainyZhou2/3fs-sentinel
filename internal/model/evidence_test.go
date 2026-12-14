package model

import (
	"testing"
	"time"
)

func TestCanonicalVersionRejectsWhitespace(t *testing.T) {
	for _, v := range []string{" 1", "1 ", "\n2", "01", "18446744073709551616", "-1"} {
		if _, err := CanonicalVersion(v); err == nil {
			t.Errorf("accepted %q", v)
		}
	}
}

func TestFreshnessBoundary(t *testing.T) {
	s := ClusterSnapshot{}
	s.Quality.StaleAfter = time.Unix(1700000000, 0)
	if !s.Stale(s.Quality.StaleAfter) {
		t.Error("snapshot is valid at expiration")
	}
}
