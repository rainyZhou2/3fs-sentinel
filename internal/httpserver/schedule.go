package httpserver

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/maintenance"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planfile"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
)

func (q selection) validSchedule() bool {
	if !q.Has("policyHash") || !q.Has("id") || q.Has("scheduleHash") != q.Has("batch") {
		return false
	}
	bound := func(key string) bool {
		n, err := strconv.ParseUint(q.Get(key), 10, 8)
		return err == nil && n > 0 && n <= 8
	}
	if !bound("maxBatch") || q.Has("batch") && (!bound("batch") || !artifact.ValidHash(q.Get("scheduleHash"))) {
		return false
	}
	q.Set("action", string(model.EvaluateMaintenanceBatch))
	a := q.action()
	return len(a.NodeIDs) <= 8 && a.Validate() == nil
}

func (v view) schedule(ctx context.Context, ns string, observedPolicy bool) (any, error) {
	in, err := maintenance.Baseline(v.snapshot, v.hash, v.policy, time.Now())
	if err != nil {
		return nil, err
	}
	size, err := strconv.Atoi(v.Get("maxBatch"))
	if err != nil {
		return nil, err
	}
	a := v.action()
	result, err := maintenance.Build(ctx, v.index.graph, in, maintenance.Request{Nodes: a.NodeIDs, Secondary: a.SecondaryNodeID, MaxBatch: size, MaxEvaluations: 16, MaxRoleChains: 4096, RoleLimit: 12})
	if err != nil {
		return nil, err
	}
	if v.Has("batch") {
		i, err := strconv.Atoi(v.Get("batch"))
		if err != nil || result.ScheduleHash != v.Get("scheduleHash") || !observedPolicy {
			return nil, fmt.Errorf("schedule or observed policy changed")
		}
		return planfile.Draft(ctx, v.snapshot, v.hash, v.policy, result, i, "", ns)
	}
	// The digest pins the full CLI schedule. The browser receives only its
	// decision factors and one bounded page of proposed role changes.
	for i := range result.Blocked {
		if alt := result.Blocked[i].Alternative; alt != nil {
			alt.Chains = nil
		}
	}
	return struct {
		maintenance.Schedule
		CanDraft bool `json:"canDraft"`
	}{result, observedPolicy && ns != ""}, nil
}

func (q selection) catalogueBoundary() (time.Time, string, error) {
	if q.Has("cursor") {
		ts, hash, ok := strings.Cut(q.Get("cursor"), ",")
		if !ok || q.Has("until") || !artifact.ValidHash(hash) {
			return time.Time{}, "", fmt.Errorf("invalid cursor")
		}
		at, err := time.Parse(time.RFC3339Nano, ts)
		if at.IsZero() {
			return time.Time{}, "", fmt.Errorf("invalid cursor time")
		}
		return at, hash, err
	}
	if q.Has("until") {
		at, err := time.Parse(time.RFC3339Nano, q.Get("until"))
		if at.IsZero() {
			return time.Time{}, "", fmt.Errorf("invalid time")
		}
		return at, "", err
	}
	return time.Time{}, "", nil
}
