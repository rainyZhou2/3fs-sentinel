package model

import (
	"fmt"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	strict "sigs.k8s.io/json"
)

// ReadProbeMode only trusts successful probes bound to the captured placement.
func (s *ClusterSnapshot) ReadProbeMode(p Policy) string {
	var mode string
	for _, path := range s.Paths {
		if path.Path != "ReadProbe" {
			continue
		}
		q := path.Quality
		if mode != "" || q.Source != "telemetry" || q.RawReference == "" || q.RawReference != s.Capabilities.TopologyFingerprint ||
			path.State != "Healthy" || !q.UsableAt(s.CreatedAt, p.Guardrails.SnapshotMaxAge) || !path.ObservedAt.Equal(q.ObservedAt) {
			return ""
		}
		var detail struct {
			Mode string `json:"mode"`
		}
		if issues, err := strict.UnmarshalStrict([]byte(path.Detail), &detail); err != nil || len(issues) != 0 || detail.Mode != "direct" && detail.Mode != "buffered" {
			return ""
		}
		mode = detail.Mode
	}
	return mode
}

func (q DataQuality) UsableAt(at time.Time, maxAge time.Duration) bool {
	return q.Complete && !q.ObservedAt.IsZero() && !q.ObservedAt.After(at) && at.Sub(q.ObservedAt) <= maxAge && (q.StaleAfter.IsZero() || at.Before(q.StaleAfter))
}

// Missing rows can identify a failed window but cannot be reconciled as measurements.
func (m TargetMetrics) SameCounterWindow(other TargetMetrics) bool {
	if !m.comparableCounters() || !other.comparableCounters() {
		return false
	}
	if m.Quality.Source == "clickhouse" && other.Quality.Source == "clickhouse" && m.Quality.RawReference != other.Quality.RawReference {
		return false
	}
	return m.WindowStart.Equal(other.WindowStart) && m.WindowEnd.Equal(other.WindowEnd) && m.Aggregation == other.Aggregation && m.SchemaVersion == other.SchemaVersion
}

func (m TargetMetrics) Aligned(other TargetMetrics) bool {
	return (m.Quality.Source != "clickhouse" || m.Quality.Complete) &&
		(other.Quality.Source != "clickhouse" || other.Quality.Complete) && m.SameCounterWindow(other)
}

func (m TargetMetrics) UsableAt(at time.Time, p Policy) bool {
	return m.comparableCounters() && m.Quality.UsableAt(at, p.Guardrails.SnapshotMaxAge) && !m.WindowEnd.After(at) && at.Sub(m.WindowEnd) <= p.Guardrails.SnapshotMaxAge && m.WindowEnd.Sub(m.WindowStart) == p.BaselineWindow && m.SchemaVersion != "" && m.Aggregation != "" && m.ReadBPS != nil && m.WriteBPS != nil
}

func (a Action) Validate() error {
	resource, target, recovery, candidate := a.ResourceID != "", a.TargetID != "" || a.State != "", len(a.RecoveryTasks) > 0, len(a.CandidateChains)+len(a.CandidateTables) > 0
	if a.Type != EvaluateMaintenanceBatch && (a.NodeIDs != nil || a.SecondaryNodeID != "") {
		return fmt.Errorf("batch fields require EvaluateMaintenanceBatch")
	}
	switch a.Type {
	case EvaluateMaintenanceBatch:
		if resource || target || candidate || recovery || len(a.NodeIDs) < 1 || len(a.NodeIDs) > 64 {
			break
		}
		validID := func(id string) bool {
			return len(id) > 0 && len(id) <= 128 && utf8.ValidString(id) && strings.TrimSpace(id) == id && strings.IndexFunc(id, unicode.IsControl) < 0
		}
		if a.SecondaryNodeID != "" && !validID(a.SecondaryNodeID) {
			return fmt.Errorf("invalid secondary node")
		}
		for i, id := range a.NodeIDs {
			if !validID(id) || i > 0 && id <= a.NodeIDs[i-1] || id == a.SecondaryNodeID {
				return fmt.Errorf("batch nodes must be distinct, sorted and separate from the secondary node")
			}
		}
		return nil
	case FailNode, FailRack, FailSSD, FailNetworkDomain, EvaluateMaintenance:
		if strings.TrimSpace(a.ResourceID) != "" && !target && !recovery && !candidate {
			return nil
		}
	case SetTargetState:
		if !resource && strings.TrimSpace(a.TargetID) != "" && a.State.Valid() && !recovery && !candidate {
			return nil
		}
	case AddRecoveryLoad:
		if !resource && !target && recovery && !candidate {
			for _, task := range a.RecoveryTasks {
				if task.Evidence != nil {
					return fmt.Errorf("simulation cannot supply measured recovery evidence")
				}
			}
			return ValidateRecoveryTasks(a.RecoveryTasks)
		}
	case EvaluateChainCandidate:
		if !resource && !target && !recovery && candidate {
			if err := validateUnique("candidate chain", a.CandidateChains, func(c Chain) string { return c.ID }); err != nil {
				return err
			}
			return validateUnique("candidate table", a.CandidateTables, func(c ChainTable) string { return c.ID + "@" + c.Version })
		}
	default:
		return fmt.Errorf("unsupported action %q", a.Type)
	}
	return fmt.Errorf("missing or incompatible fields for action %q", a.Type)
}
func (s ServingState) Valid() bool {
	return s == Serving || s == Syncing || s == Offline || s == Unknown
}

func ValidateRecoveryTasks(tasks []RecoveryTask) error {
	if err := validateUnique("recovery task", tasks, func(t RecoveryTask) string { return t.ID }); err != nil {
		return err
	}
	for _, task := range tasks {
		if task.SourceTargetID == "" || task.DestinationTargetID == "" || task.SourceTargetID == task.DestinationTargetID {
			return fmt.Errorf("recovery %q requires distinct target IDs", task.ID)
		}
		if task.Evidence != nil && !task.Evidence.validFor(task) {
			return fmt.Errorf("invalid progress evidence for recovery %q", task.ID)
		}
		cap := task.NetworkCapacityBPS
		if !finiteRange(cap.Lower, 0, math.MaxFloat64) || !finiteRange(cap.Upper, cap.Lower, math.MaxFloat64) || cap.Known && cap.Unit != "B/s" {
			return fmt.Errorf("invalid network estimate for recovery %q", task.ID)
		}
		for _, v := range []*float64{task.PolicyLimitBPS, task.NetworkProductionBPS} {
			if v != nil && !finiteRange(*v, 0, math.MaxFloat64) {
				return fmt.Errorf("invalid recovery bandwidth for %q", task.ID)
			}
		}
	}
	return nil
}

// External failure groups may describe placement, never create resource identities.
func (d FailureDomain) ValidateGroup() error {
	switch strings.ToLower(strings.TrimSpace(d.Type)) {
	case "node", "ssd", "physicaldevice", "target":
		return fmt.Errorf("reserved failure domain type %q", d.Type)
	}
	if d.ID == "" || d.Type == "" || strings.Contains(d.Type, "/") || strings.TrimSpace(d.Type) != d.Type || strings.TrimSpace(d.ID) != d.ID {
		return fmt.Errorf("invalid failure domain %q", d.ID)
	}
	id := func(s string) string { return s }
	if err := validateUnique("domain member node", d.NodeIDs, id); err != nil {
		return err
	}
	return validateUnique("domain member device", d.DeviceIDs, id)
}

func validateEvidence(s *ClusterSnapshot, targets map[string]Target) error {
	if err := ValidateRecoveryTasks(s.Recoveries); err != nil {
		return err
	}
	for _, task := range s.Recoveries {
		for _, id := range []string{task.SourceTargetID, task.DestinationTargetID} {
			if _, ok := targets[id]; !ok {
				return fmt.Errorf("recovery %q references missing target %q", task.ID, id)
			}
		}
	}
	if err := validateUnique("path", s.Paths, func(p PathHealth) string { return p.Path }); err != nil {
		return err
	}
	if err := validateUnique("workload", s.Workloads, func(w WorkloadRecord) string { return w.ID }); err != nil {
		return err
	}
	for _, w := range s.Workloads {
		if w.WindowStart.IsZero() || !w.WindowEnd.After(w.WindowStart) || w.ObservedP99MS != nil && !finiteRange(*w.ObservedP99MS, 0, math.MaxFloat64) {
			return fmt.Errorf("invalid workload %q", w.ID)
		}
	}
	if err := validateUnique("failure domain", s.FailureDomains, func(d FailureDomain) string { return d.Type + "/" + d.ID }); err != nil {
		return err
	}
	for _, d := range s.FailureDomains {
		if d.ID == "" || d.Type == "" || strings.Contains(d.Type, "/") {
			return fmt.Errorf("invalid failure domain %q", d.ID)
		}
	}
	return nil
}
