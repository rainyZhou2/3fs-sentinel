package recovery

import (
	"context"
	"math"
)

type completion struct {
	remaining, seconds, rate float64
	bottlenecks              map[string]bool
}

// Each epoch ends with at least one completion. Unused shares remain reserved
// until that boundary so simultaneous streams cannot oversubscribe a resource.
func schedule(ctx context.Context, streams []stream, fast bool, peak map[string]Load) ([]completion, error) {
	jobs := make([]completion, len(streams))
	for i, st := range streams {
		jobs[i] = completion{remaining: st.bytes, bottlenecks: map[string]bool{}}
	}
	for range streams {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		reads, writes, paths := map[string]int{}, map[string]int{}, map[string]int{}
		for i, j := range jobs {
			if j.remaining > 0 {
				st := streams[i]
				reads[st.source]++
				writes[st.destination]++
				paths[st.path]++
			}
		}
		if len(reads) == 0 {
			break
		}
		duration := math.Inf(1)
		loads := map[string]Load{}
		for i, st := range streams {
			j := &jobs[i]
			if j.remaining <= 0 {
				continue
			}
			network := st.networkLow
			if fast {
				network = st.networkHigh
			}
			read, write, path := st.read/float64(reads[st.source]), st.write/float64(writes[st.destination]), network/float64(paths[st.path])
			j.rate = min(read, write, path, st.limit)
			if j.rate == read {
				j.bottlenecks["sourceRead"] = true
			}
			if j.rate == write {
				j.bottlenecks["destinationWrite"] = true
			}
			if j.rate == path {
				j.bottlenecks["network"] = true
			}
			if j.rate == st.limit {
				j.bottlenecks["policy"] = true
			}
			duration = min(duration, j.remaining/j.rate)
			src := loads[st.source]
			src.Read += j.rate
			loads[st.source] = src
			dst := loads[st.destination]
			dst.Write += j.rate
			loads[st.destination] = dst
		}
		if math.IsInf(duration, 0) || duration <= 0 {
			return nil, &BudgetError{Reason: "recovery duration outside numeric range"}
		}
		for id, load := range loads {
			old := peak[id]
			peak[id] = Load{Read: max(load.Read, old.Read), Write: max(load.Write, old.Write), Known: true}
		}
		for i := range jobs {
			j := &jobs[i]
			if j.remaining <= 0 {
				continue
			}
			j.seconds += duration
			if math.IsInf(j.seconds, 0) {
				return nil, &BudgetError{Reason: "recovery completion outside numeric range"}
			}
			if j.remaining/j.rate <= duration {
				j.remaining = 0
			} else {
				j.remaining -= duration * j.rate
			}
		}
	}
	return jobs, nil
}
