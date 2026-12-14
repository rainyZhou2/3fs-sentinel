package planner

import (
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

// A capture can consolidate samples from different instants. The publication
// time cannot extend a measurement's validity or move it past an event.
func decisionEvidence(s *model.ClusterSnapshot, use func(time.Time, time.Time)) {
	quality := func(q model.DataQuality) { use(q.ObservedAt, q.StaleAfter) }
	quality(s.Quality)
	for i := range s.Nodes {
		quality(s.Nodes[i].Quality)
	}
	for i := range s.Targets {
		quality(s.Targets[i].Quality)
	}
	for i := range s.Chains {
		quality(s.Chains[i].Quality)
	}
	for i := range s.ChainTables {
		quality(s.ChainTables[i].Quality)
	}
	for i := range s.Metrics {
		m := &s.Metrics[i]
		quality(m.Quality)
		use(m.WindowEnd, time.Time{})
	}
	for _, p := range s.Paths {
		quality(p.Quality)
		use(p.ObservedAt, time.Time{})
	}
	for _, task := range s.Recoveries {
		if e := task.Evidence; e != nil {
			use(e.ObservedAt, time.Time{})
			use(e.WindowEnd, time.Time{})
		}
	}
}

func ValidUntil(s *model.ClusterSnapshot, policy model.Policy) time.Time {
	age := policy.Guardrails.SnapshotMaxAge
	deadline := s.Quality.StaleAfter
	shorten := func(t time.Time) {
		if !t.IsZero() && t.Before(deadline) {
			deadline = t
		}
	}
	shorten(s.ObservedAt.Add(age))
	decisionEvidence(s, func(at, expiry time.Time) {
		shorten(expiry)
		if !at.IsZero() {
			shorten(at.Add(age))
		}
	})
	return deadline
}

// EvidenceAfter is required for a new observation, including when replaying
// historical recovery. Missing samples cannot establish an event boundary.
func EvidenceAfter(s *model.ClusterSnapshot, boundary time.Time) bool {
	valid := s.ObservedAt.After(boundary) && !s.ObservedAt.After(s.CreatedAt)
	decisionEvidence(s, func(at, _ time.Time) { valid = valid && at.After(boundary) && !at.After(s.CreatedAt) })
	return valid
}
