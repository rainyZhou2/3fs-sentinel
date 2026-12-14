package model

import (
	"encoding/hex"
	"fmt"
	"strings"
)

const SimulatorVersion = "maintenance-v6"

func (input SimulationInput) Validate() error {
	if err := input.Policy.Validate(); err != nil {
		return err
	}
	if input.SimulatorVersion != SimulatorVersion {
		return fmt.Errorf("unsupported simulator version %q", input.SimulatorVersion)
	}
	if len(input.Actions) > 256 {
		return fmt.Errorf("action count exceeds 256")
	}
	placement := false
	for _, action := range input.Actions {
		if action.Type == EvaluateMaintenanceBatch && len(input.Actions) != 1 {
			return fmt.Errorf("a reviewed batch must be the only action")
		}
		if action.Type == EvaluateChainCandidate {
			if placement {
				return fmt.Errorf("combine candidate chains in one placement action")
			}
			placement = true
		}
		if err := action.Validate(); err != nil {
			return err
		}
	}
	hash, digest := strings.CutPrefix(input.SnapshotHash, "sha256:")
	if !digest || len(hash) != 64 || strings.ToLower(hash) != hash || input.PolicyHash == "" {
		return fmt.Errorf("snapshotHash, policyHash and simulatorVersion are required")
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return fmt.Errorf("invalid snapshot hash: %w", err)
	}
	policyHash, err := CanonicalHash(input.Policy)
	if err != nil {
		return err
	}
	if policyHash != input.PolicyHash {
		return fmt.Errorf("policy hash does not match policy")
	}
	return nil
}
