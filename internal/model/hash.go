package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"time"
)

var fingerprintPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

func ValidTopologyFingerprint(pin string) bool { return fingerprintPattern.MatchString(pin) }

func CanonicalHash(v any) (string, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("canonical JSON marshal: %w", err)
	}
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func DefaultPolicy(cluster string) Policy {
	return Policy{
		Name: "default", ClusterRef: cluster, Mode: "recommend",
		RequiredSpread: "node", PreferredSpread: "rack",
		Guardrails: Guardrails{
			MinServingTargetsPerChain: 2, MaxAffectedChainRatio: 1,
			MaxProjectedTargetUtilization: 0.8, MaxConcurrentRecoveries: 4,
			SnapshotMaxAge: time.Minute, RequireApproval: true,
			AllowedActions: []string{"Recommend", "EmitEvent"},
		},
		BaselineWindow:                    30 * time.Minute,
		RedistributionModels:              []string{"proportional", "uniform"},
		ReserveProductionBandwidthPercent: 50,
	}
}
