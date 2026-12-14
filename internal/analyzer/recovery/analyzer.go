package recovery

import (
	"context"
	"math"
	"sort"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

type Analyzer struct{}
type BudgetError struct{ Reason string }

func (e *BudgetError) Error() string { return e.Reason }

type Load struct {
	Read, Write float64
	Known       bool
}
type Projection struct {
	Results []model.RecoveryResult
	Peak    map[string]Load
}

func Production(g *graph.Graph, p model.Policy, id string) Load {
	m, ok := g.MetricsForTarget(id)
	if !ok || !m.UsableAt(g.Snapshot().CreatedAt, p) || m.BackgroundRead == nil || m.BackgroundWrite == nil {
		return Load{}
	}
	read, write := *m.ReadBPS+*m.BackgroundRead, *m.WriteBPS+*m.BackgroundWrite
	return Load{read, write, !math.IsInf(read, 0) && !math.IsInf(write, 0)}
}

func (a Analyzer) Analyze(ctx context.Context, g *graph.Graph, p model.Policy, tasks []model.RecoveryTask) ([]model.RecoveryResult, error) {
	result, err := a.Project(ctx, g, p, tasks, nil)
	return result.Results, err
}

type stream struct {
	source, destination, path                          string
	read, write, networkLow, networkHigh, limit, bytes float64
}

func (Analyzer) Project(ctx context.Context, g *graph.Graph, p model.Policy, tasks []model.RecoveryTask, projected map[string]Load) (Projection, error) {
	if err := ctx.Err(); err != nil {
		return Projection{}, err
	}
	if err := p.Validate(); err != nil {
		return Projection{}, err
	}
	if len(tasks) > p.Guardrails.MaxConcurrentRecoveries || len(tasks) > 1024 {
		return Projection{}, &BudgetError{Reason: "recovery task count exceeds concurrency or simulation budget"}
	}
	if err := model.ValidateRecoveryTasks(tasks); err != nil {
		return Projection{}, err
	}
	if len(tasks) == 0 {
		return Projection{}, nil
	}
	tasks = append([]model.RecoveryTask(nil), tasks...)
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })
	streams := make([]stream, len(tasks))
	out := Projection{Results: make([]model.RecoveryResult, len(tasks)), Peak: map[string]Load{}}
	reserve := p.ReserveProductionBandwidthPercent / 100
	available := func(capacity *float64, production float64) float64 {
		if capacity == nil {
			return 0
		}
		return *capacity - math.Max(production, *capacity*reserve)
	}
	production := func(id string) Load {
		if load, ok := projected[id]; ok {
			return load
		}
		return Production(g, p, id)
	}
	var window model.TargetMetrics
	paths := map[string]model.RecoveryTask{}
	unmeasured := len(model.UnmeasuredSyncs(g.Snapshot().Targets, tasks)) > 0
	uncertain := false
	for i, task := range tasks {
		result := model.RecoveryResult{TaskID: task.ID, EffectiveBandwidth: model.Estimate{Unit: "B/s", Method: "average over equal-share completion epochs", Confidence: "Unknown"}, RecoverySeconds: model.Estimate{Unit: "s", Method: "pending bytes with shared source, destination, network and policy budgets", Confidence: "Unknown"}}
		st := stream{source: task.SourceTargetID, destination: task.DestinationTargetID, path: task.NetworkPathID, limit: math.Inf(1)}
		src, _ := g.Target(st.source)
		dst, _ := g.Target(st.destination)
		sm, _ := g.MetricsForTarget(st.source)
		dm, _ := g.MetricsForTarget(st.destination)
		if unmeasured {
			result.Limitations = append(result.Limitations, "syncing target lacks recovery measurements")
		}
		if e := task.Evidence; e != nil {
			chain, _ := g.Chain(e.ChainID)
			now := g.Snapshot().CreatedAt
			age := p.Guardrails.SnapshotMaxAge
			if !e.Matches(chain, src, dst) || !src.Quality.UsableAt(now, age) || !dst.Quality.UsableAt(now, age) || !chain.Quality.UsableAt(now, age) || g.Snapshot().ConfigChangedDuringCapture {
				result.Limitations = append(result.Limitations, "recovery endpoints, state or chain version unconfirmed")
			}
			if e.ObservedAt.After(now) || now.Sub(e.ObservedAt) > age || e.WindowEnd.After(e.ObservedAt) || !e.WindowStart.Equal(sm.WindowStart) || !e.WindowEnd.Equal(sm.WindowEnd) {
				result.Limitations = append(result.Limitations, "stale or misaligned recovery observations")
			}
			if bytes := e.Remaining(); bytes == nil || task.PendingSyncBytes == nil || *bytes != *task.PendingSyncBytes {
				result.Limitations = append(result.Limitations, "recovery counters unavailable or inconsistent")
			}
		}
		if i == 0 {
			window = sm
		}
		if !sm.Aligned(window) || !dm.Aligned(window) {
			result.Limitations = append(result.Limitations, "recovery metric windows or schemas differ")
		}
		sl, dl := production(st.source), production(st.destination)
		st.read = available(sm.SafeReadBPS, sl.Read)
		st.write = available(dm.SafeWriteBPS, dl.Write)
		if src.State != model.Serving || !sl.Known || st.read <= 0 {
			result.Limitations = append(result.Limitations, "source read budget unknown or exhausted")
		}
		if (dst.State != model.Serving && dst.State != model.Syncing) || !dl.Known || st.write <= 0 {
			result.Limitations = append(result.Limitations, "destination write budget unknown or exhausted")
		}
		if task.PolicyLimitBPS != nil {
			st.limit = *task.PolicyLimitBPS
			if st.limit <= 0 {
				result.Limitations = append(result.Limitations, "policy limit exhausted")
			}
		}
		cap := task.NetworkCapacityBPS
		if task.NetworkProductionBPS != nil && cap.Known && st.path != "" && cap.Method != "" && cap.Confidence != "" && cap.Confidence != "Unknown" {
			st.networkLow = available(&cap.Lower, *task.NetworkProductionBPS)
			st.networkHigh = available(&cap.Upper, *task.NetworkProductionBPS)
		}
		if st.networkLow <= 0 {
			result.Limitations = append(result.Limitations, "network production or capacity unknown or exhausted")
		}
		if previous, ok := paths[st.path]; ok && (previous.NetworkCapacityBPS.Lower != cap.Lower || previous.NetworkCapacityBPS.Upper != cap.Upper || previous.NetworkProductionBPS == nil || task.NetworkProductionBPS == nil || *previous.NetworkProductionBPS != *task.NetworkProductionBPS) {
			result.Limitations = append(result.Limitations, "shared network budgets disagree")
		}
		paths[st.path] = task
		if task.PendingSyncBytes == nil {
			result.Limitations = append(result.Limitations, "pending sync bytes unknown")
		} else {
			st.bytes = float64(*task.PendingSyncBytes)
		}
		uncertain = uncertain || len(result.Limitations) > 0
		streams[i], out.Results[i] = st, result
	}
	if uncertain {
		for i := range out.Results {
			if len(out.Results[i].Limitations) == 0 {
				out.Results[i].Limitations = []string{"concurrent recovery schedule has incomplete evidence"}
			}
		}
		return out, nil
	}
	slow, err := schedule(ctx, streams, false, out.Peak)
	if err != nil {
		return Projection{}, err
	}
	fast, err := schedule(ctx, streams, true, out.Peak)
	if err != nil {
		return Projection{}, err
	}
	for i, st := range streams {
		result := &out.Results[i]
		result.RecoverySeconds.Known = true
		result.RecoverySeconds.Lower, result.RecoverySeconds.Upper = fast[i].seconds, slow[i].seconds
		result.RecoverySeconds.Confidence = "MetricEstimated"
		result.EffectiveBandwidth.Known = true
		result.EffectiveBandwidth.Confidence = "MetricEstimated"
		if st.bytes > 0 {
			result.EffectiveBandwidth.Lower = st.bytes / slow[i].seconds
			result.EffectiveBandwidth.Upper = st.bytes / fast[i].seconds
		}
		for name := range slow[i].bottlenecks {
			result.Bottlenecks = append(result.Bottlenecks, name)
		}
		sort.Strings(result.Bottlenecks)
	}
	return out, nil
}
