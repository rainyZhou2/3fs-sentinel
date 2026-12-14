package main

import (
	"errors"
	"time"
)

type limits struct {
	Duration        time.Duration `json:"durationNs"`
	Interval        time.Duration `json:"intervalNs"`
	Timeout         time.Duration `json:"timeoutNs"`
	MaxGap          time.Duration `json:"maxGapNs"`
	MaxAge          time.Duration `json:"maxAgeNs"`
	Recovery        time.Duration `json:"recoveryNs"`
	MaxImpaired     time.Duration `json:"maxImpairedNs"`
	RequireFailover bool          `json:"requireFailover"`
}

func (l limits) validate() error {
	switch {
	case l.Interval < time.Second || l.Interval > 5*time.Minute || l.Duration < 2*l.Interval || l.Duration > 24*time.Hour:
		return errors.New("duration must span at least two polling intervals and at most 24h; interval must be 1s to 5m")
	case l.Timeout < 100*time.Millisecond || l.Timeout >= l.Interval || l.MaxGap <= l.Interval || l.MaxGap > 3*l.Interval:
		return errors.New("timeout must be at least 100ms and shorter than interval; max-gap must be above one and at most three intervals")
	case l.MaxAge < time.Second || l.MaxAge > 24*time.Hour || l.Recovery < l.Interval || l.Recovery > time.Hour || l.MaxImpaired < 0 || l.MaxImpaired > time.Hour:
		return errors.New("max-age must be 1s to 24h, recovery one interval to 1h and max-impaired 0 to 1h")
	}
	return nil
}

type sample struct {
	Peer            string        `json:"peerSha256,omitempty"`
	CaptureComplete *bool         `json:"lastCaptureComplete,omitempty"`
	Leader          *bool         `json:"leader"`
	Status          string        `json:"status"`
	Fatal           bool          `json:"fatal,omitempty"`
	Hash            string        `json:"snapshotHash,omitempty"`
	Policy          string        `json:"policyHash,omitempty"`
	Version         string        `json:"configVersion,omitempty"`
	Created         *time.Time    `json:"createdAt,omitempty"`
	Observed        *time.Time    `json:"observedAt,omitempty"`
	Age             *int64        `json:"ageSeconds,omitempty"`
	Elapsed         time.Duration `json:"latencyNs"`
}

type monitor struct {
	Limits                                 limits        `json:"limits"`
	Polls                                  int           `json:"polls"`
	ImpairedPolls                          int           `json:"impairedPolls"`
	Advances                               int           `json:"newPublications"`
	NewObservations                        int           `json:"newObservations"`
	Leader                                 int           `json:"leaderSlot"`
	Changes                                int           `json:"leaderChanges"`
	Confirmed                              int           `json:"confirmedChanges"`
	LastHash                               string        `json:"lastConvergedHash"`
	Elapsed                                time.Duration `json:"elapsedNs"`
	MaxGap                                 time.Duration `json:"maxPollGapNs"`
	Impaired                               time.Duration `json:"impairedNs"`
	LongestRecovery                        time.Duration `json:"longestRecoveryNs"`
	Phase                                  string        `json:"phase"`
	started, previous, lastGood, changedAt time.Time
	seen, published                        [2]time.Time
	seenHash                               [2]string
	lastCreated                            time.Time
	lastSource, unavailableAt              time.Time
}

func (m *monitor) observe(at time.Time, pair [2]sample) error {
	first := m.Polls == 0
	m.Polls++
	if first {
		m.started, m.previous = at, at
	}
	gap := at.Sub(m.previous)
	m.previous = at
	m.Elapsed = at.Sub(m.started)
	m.MaxGap = max(m.MaxGap, gap)
	if !first && (gap <= 0 || gap > m.Limits.MaxGap) {
		return errors.New("monitor_gap")
	}
	elected := 0
	for i, p := range pair {
		if p.Fatal {
			return errors.New(p.Status)
		}
		if p.Leader != nil && *p.Leader {
			if elected != 0 {
				return errors.New("multiple_leader_claims")
			}
			elected = i + 1
		}
		if p.Status == "ok" && (p.Leader == nil || p.Observed == nil) {
			return errors.New("invalid_sample")
		}
		// Manifest integrity is independent of freshness and capture health.
		if p.Observed != nil {
			if p.Created == nil || p.Hash == "" || p.Created.Before(*p.Observed) || p.Created.After(at) {
				return errors.New("invalid_sample")
			}
			if p.Observed.Before(m.seen[i]) || p.Created.Before(m.published[i]) {
				return errors.New("snapshot_regressed")
			}
			if p.Created.Equal(m.published[i]) && p.Hash != m.seenHash[i] {
				return errors.New("conflicting_publication")
			}
			m.seen[i], m.published[i], m.seenHash[i] = *p.Observed, *p.Created, p.Hash
		}
	}
	a, b := pair[0], pair[1]
	if a.Peer != "" && a.Peer == b.Peer {
		return errors.New("same_replica_address")
	}
	converged := elected != 0 && a.Status == "ok" && b.Status == "ok" && a.Hash == b.Hash &&
		a.Version == b.Version && a.Policy == b.Policy && a.Observed.Equal(*b.Observed) && a.Created.Equal(*b.Created)
	if first {
		if !converged {
			return errors.New("no_healthy_baseline")
		}
		m.Leader, m.LastHash, m.lastSource, m.lastCreated = elected, a.Hash, *a.Observed, *a.Created
	} else if elected != 0 && m.Leader != elected {
		if !m.changedAt.IsZero() {
			return errors.New("takeover_interrupted")
		}
		m.Changes++
		m.Leader, m.changedAt = elected, at
	}
	recovering := m.Phase != "stable" && !first
	if converged && a.Hash != m.LastHash {
		if !a.Created.After(m.lastCreated) {
			return errors.New("non_advancing_publication")
		}
		m.Advances++
		m.LastHash, m.lastCreated = a.Hash, *a.Created
		if a.Observed.After(m.lastSource) {
			m.NewObservations++
			m.lastSource = *a.Observed
		}
	}
	if (a.Status != "ok" || b.Status != "ok" || elected == 0) && m.unavailableAt.IsZero() {
		m.unavailableAt = at
	}
	if !m.unavailableAt.IsZero() {
		if converged && a.Observed.After(m.unavailableAt) {
			m.unavailableAt = time.Time{}
		} else {
			converged = false
		}
	}
	// A new leader serving an artifact created before the role change is
	// insufficient evidence of a working collection and publication loop.
	if !m.changedAt.IsZero() {
		if converged && a.Observed.After(m.changedAt) {
			m.Confirmed++
			m.changedAt = time.Time{}
		} else {
			converged = false
		}
	}
	if !converged || recovering {
		m.Impaired += gap
		m.LongestRecovery = max(m.LongestRecovery, at.Sub(m.lastGood))
		if at.Sub(m.lastGood) > m.Limits.Recovery {
			return errors.New("recovery_timeout")
		}
		if m.Impaired > m.Limits.MaxImpaired {
			return errors.New("impairment_budget_exceeded")
		}
	}
	if !converged {
		m.ImpairedPolls++
		m.Phase = "impaired"
		if !m.changedAt.IsZero() || !m.unavailableAt.IsZero() {
			m.Phase = "awaiting_new_publication"
		}
		return nil
	}
	m.Phase, m.lastGood = "stable", at
	return nil
}

func (m monitor) finish() error {
	switch {
	case m.Polls < 3 || m.Elapsed < m.Limits.Duration:
		return errors.New("duration_not_covered")
	case m.Phase != "stable" || m.Confirmed != m.Changes:
		return errors.New("incomplete_recovery")
	case m.Advances == 0:
		return errors.New("no_new_publication")
	case m.NewObservations == 0:
		return errors.New("no_new_observation")
	case m.Limits.RequireFailover && m.Confirmed == 0:
		return errors.New("no_confirmed_failover")
	}
	return nil
}
func (m monitor) covered24h() bool {
	return m.Limits.Duration >= 24*time.Hour && m.Elapsed >= 24*time.Hour && m.finish() == nil
}
