package model

import "slices"

func (c CapabilitySet) HasTopologyRPCs() bool {
	for _, name := range []string{"Capabilities", "ListNodes", "ListTargets", "ListChains", "ListChainTables"} {
		if !slices.Contains(c.SupportedRPCs, name) {
			return false
		}
	}
	return true
}
