package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

func testLimits() limits {
	return limits{Duration: 6 * time.Second, Interval: time.Second, Timeout: 750 * time.Millisecond, MaxGap: 2 * time.Second, MaxAge: time.Minute, Recovery: 4 * time.Second, MaxImpaired: 5 * time.Second, RequireFailover: true}
}

func pair(leader int, hash string, at time.Time) [2]sample {
	var values [2]sample
	for i := range values {
		elected := i+1 == leader
		values[i] = sample{Leader: &elected, Hash: "sha256:" + strings.Repeat(hash, 64), Observed: &at, Created: &at, Status: "ok"}
	}
	return values
}

func TestTakeoverNeedsFreshPublicationOnBothReplicas(t *testing.T) {
	now := time.Now()
	m := monitor{Limits: testLimits()}
	for step := 0; step <= 6; step++ {
		at := now.Add(time.Duration(step) * time.Second)
		values := pair(1, "a", now)
		switch step {
		case 1:
			values[0] = sample{Status: "unreachable"}
		case 2:
			values = pair(2, "b", now.Add(time.Second))
		case 3:
			values = pair(2, "c", at)
			values[0] = pair(2, "b", now.Add(time.Second))[0]
		case 4, 5, 6:
			values = pair(2, "c", now.Add(3*time.Second))
		}
		if err := m.observe(at, values); err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
		if step < 4 && m.Confirmed != 0 {
			t.Fatal("old or divergent snapshot accepted")
		}
	}
	if err := m.finish(); err != nil || m.Confirmed != 1 || m.covered24h() {
		t.Fatal(m, err)
	}
}

func TestMonitorGates(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name   string
		adjust func(*[2]sample)
		delay  time.Duration
		want   string
	}{
		{"both leaders", func(p *[2]sample) { p[1].Leader = p[0].Leader }, time.Second, "multiple_leader_claims"},
		{"bad credentials", func(p *[2]sample) { p[1] = sample{Status: "auth_failed", Fatal: true} }, time.Second, "auth_failed"},
		{"rollback", func(p *[2]sample) { *p = pair(1, "b", now.Add(-time.Second)) }, time.Second, "snapshot_regressed"},
		{"gap", func(*[2]sample) {}, 3 * time.Second, "monitor_gap"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := monitor{Limits: testLimits()}
			values := pair(1, "a", now)
			if err := m.observe(now, values); err != nil {
				t.Fatal(err)
			}
			tc.adjust(&values)
			if err := m.observe(now.Add(tc.delay), values); err == nil || err.Error() != tc.want {
				t.Fatal(err)
			}
		})
	}
}

func TestRecoveryAndCoverageLimits(t *testing.T) {
	now := time.Now()
	for _, test := range []string{"no_new_publication", "no_confirmed_failover", "recovery_timeout", "no_healthy_baseline", "incomplete_recovery"} {
		t.Run(test, func(t *testing.T) {
			m := monitor{Limits: testLimits()}
			var err error
			for step := 0; step <= 6 && err == nil; step++ {
				at := now.Add(time.Duration(step) * time.Second)
				values := pair(1, "a", now)
				switch test {
				case "no_confirmed_failover":
					if step >= 3 {
						values = pair(1, "b", now.Add(3*time.Second))
					}
				case "recovery_timeout":
					if step >= 1 {
						values = pair(0, "a", now)
					}
				case "no_healthy_baseline":
					values[0].Status = "stale"
				case "incomplete_recovery":
					if step == 6 {
						values = pair(2, "a", now)
					}
				}
				err = m.observe(at, values)
			}
			if err == nil {
				err = m.finish()
			}
			if err == nil || err.Error() != test {
				t.Fatal(test, err)
			}
		})
	}
}

func TestElapsed24HoursDoesNotReplaceSampling(t *testing.T) {
	now := time.Now()
	cfg := testLimits()
	cfg.RequireFailover = false
	cfg.Duration = 24 * time.Hour
	cfg.Interval = time.Minute
	cfg.MaxGap = 2 * time.Minute
	cfg.MaxAge = 3 * time.Minute
	cfg.Recovery = 3 * time.Minute
	cfg.MaxImpaired = 3 * time.Minute
	m := monitor{Limits: cfg}
	for step := 0; step <= 1440; step++ {
		at := now.Add(time.Duration(step) * time.Minute)
		values := pair(1, "a", at)
		for i := range values {
			values[i].Hash = at.String()
		}
		if err := m.observe(at, values); err != nil {
			t.Fatal(err)
		}
		if step < 1440 && m.covered24h() {
			t.Fatal("premature coverage")
		}
	}
	if m.finish() != nil || !m.covered24h() {
		t.Fatal("expected logical coverage")
	}
	if cfg.validate() != nil {
		t.Fatal("invalid baseline")
	}
}

func TestCanceledRunDoesNotPass(t *testing.T) {
	cfg := validOptions(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var result strings.Builder
	if err := cfg.run(ctx, &result); err == nil || !strings.Contains(result.String(), `"kind":"summary"`) || strings.Contains(result.String(), `"passed":true`) {
		t.Fatal(err, result.String())
	}
}

func TestOutageCannotRecoverOnPreviouslyObservedData(t *testing.T) {
	now := time.Now()
	cfg := testLimits()
	cfg.RequireFailover = false
	m := monitor{Limits: cfg}
	for step := 0; step < 5; step++ {
		at := now.Add(time.Duration(step) * time.Second)
		values := pair(1, "b", now.Add(time.Second))
		if step == 0 {
			values = pair(1, "a", now)
		}
		if step == 2 {
			values[1] = sample{Status: "snapshot_unavailable"}
		}
		if err := m.observe(at, values); err != nil {
			t.Fatal(err)
		}
	}
	if m.Phase == "stable" {
		t.Fatal("pre-outage artifact did not establish restored publication")
	}
	at := now.Add(5 * time.Second)
	if err := m.observe(at, pair(1, "c", at)); err != nil || m.Phase != "stable" {
		t.Fatal(m, err)
	}
}

func TestBudgetAndRepeatedTransitions(t *testing.T) {
	now := time.Now()
	cfg := testLimits()
	for _, name := range []string{"takeover_interrupted", "impairment_budget_exceeded"} {
		m := monitor{Limits: cfg}
		if name == "impairment_budget_exceeded" {
			m.Limits.MaxImpaired = time.Second
		}
		if err := m.observe(now, pair(1, "a", now)); err != nil {
			t.Fatal(err)
		}
		if err := m.observe(now.Add(time.Second), pair(2, "a", now)); err != nil {
			t.Fatal(err)
		}
		next := 2
		if name == "takeover_interrupted" {
			next = 1
		}
		if err := m.observe(now.Add(2*time.Second), pair(next, "b", now.Add(2*time.Second))); err == nil || err.Error() != name {
			t.Fatal(name, err)
		}
	}
}

func TestDuplicatePeerIsNotTwoReplicas(t *testing.T) {
	now := time.Now()
	cfg := monitor{Limits: testLimits()}
	values := pair(1, "a", now)
	values[0].Peer, values[1].Peer = "same", "same"
	if err := cfg.observe(now, values); err == nil || err.Error() != "same_replica_address" {
		t.Fatal(err)
	}
}

func TestBudgetValidation(t *testing.T) {
	tests := []func(*limits){
		func(l *limits) { l.Duration = 0 }, func(l *limits) { l.Duration = 25 * time.Hour }, func(l *limits) { l.MaxGap = 4 * l.Interval },
		func(l *limits) { l.Timeout = l.Interval }, func(l *limits) { l.MaxAge = 0 }, func(l *limits) { l.Recovery = 0 },
		func(l *limits) { l.MaxImpaired = -1 }, func(l *limits) { l.Interval = time.Millisecond },
	}
	for i, change := range tests {
		cfg := testLimits()
		change(&cfg)
		if cfg.validate() == nil {
			t.Error("accepted invalid budget", i)
		}
	}
}

func TestIndependentPublicationAndObservationClocks(t *testing.T) {
	now := time.Now()
	cfg := testLimits()
	cfg.RequireFailover = false
	m := monitor{Limits: cfg}
	for i := 0; i <= 6; i++ {
		at := now.Add(time.Duration(i) * time.Second)
		v := pair(1, string(rune('a'+i)), now)
		for j := range v {
			v[j].Created = &at
		}
		if err := m.observe(at, v); err != nil {
			t.Fatal(i, err)
		}
	}
	if err := m.finish(); err == nil || err.Error() != "no_new_observation" || m.Advances != 6 || m.NewObservations != 0 {
		t.Fatal(m, err)
	}
	at := now.Add(7 * time.Second)
	if err := m.observe(at, pair(1, "f", at)); err != nil || m.finish() != nil || m.NewObservations != 1 {
		t.Fatal(m, err)
	}
	for _, status := range []string{"stale", "capture_incomplete", "role_changed_during_poll"} {
		stale := pair(1, "a", now.Add(-2*time.Minute))
		stale[0].Status = status
		copy := m
		if err := copy.observe(at.Add(time.Second), stale); err == nil || err.Error() != "snapshot_regressed" {
			t.Fatal(status, err)
		}
	}
}
