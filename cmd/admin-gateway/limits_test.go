package main

import "testing"

func TestGatewayLimits(t *testing.T) {
	for _, c := range [][4]int{{0, 1, 1, 1}, {1, 0, 1, 1}, {1, 2, 1, 1}, {33, 1, 1, 1}, {1, 1, 9, 1}, {1, 1, 1, 5}, {1, 1, 0, 1}, {1, 1, 1, 0}} {
		if err := validateRPCLimits(c[0], c[1], c[2], c[3]); err == nil {
			t.Errorf("accepted %v", c)
		}
	}
	for _, c := range [][4]int{{1, 1, 1, 1}, {32, 32, 8, 4}, {6, 6, 4, 2}} {
		if err := validateRPCLimits(c[0], c[1], c[2], c[3]); err != nil {
			t.Errorf("rejected %v: %v", c, err)
		}
	}
}
