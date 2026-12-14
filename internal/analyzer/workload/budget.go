package workload

import (
	"context"
	"errors"
	"fmt"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

const (
	maxRecords        = 50_000
	maxPositions      = 2_000_000
	maxFindingVisits  = 2_000_000
	maxFindingIDBytes = 16 << 20
)

var ErrBudgetExceeded = errors.New("WorkloadBudgetExceeded")

// Count repeated mappings before materializing any links. Division keeps
// the bound safe even for a very wide table shared by many breached jobs.
func CheckBudget(ctx context.Context, s *model.ClusterSnapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(s.Workloads) > maxRecords {
		return fmt.Errorf("%w: records exceed %d", ErrBudgetExceeded, maxRecords)
	}
	fanout := map[string]int{}
	for _, w := range s.Workloads {
		if err := ctx.Err(); err != nil {
			return err
		}
		if w.MappingTrusted && w.SLOBreached == model.SLOBreached {
			fanout[w.ChainTableID]++
		}
	}
	if len(fanout) == 0 {
		return nil
	}
	width := make(map[string]int, len(s.Chains))
	for _, c := range s.Chains {
		if err := ctx.Err(); err != nil {
			return err
		}
		width[c.ID] = len(c.OrderedTargetIDs)
	}
	left := maxPositions
	for _, table := range s.ChainTables {
		if err := ctx.Err(); err != nil {
			return err
		}
		count := fanout[table.ID]
		if count == 0 {
			continue
		}
		for _, id := range table.ChainIDs {
			if err := ctx.Err(); err != nil {
				return err
			}
			positions := max(1, width[id])
			if positions > left/count {
				return fmt.Errorf("%w: positions exceed %d", ErrBudgetExceeded, maxPositions)
			}
			left -= positions * count
		}
	}
	return nil
}

type linkBudget struct{ visits, bytes int }

func (b *linkBudget) link(ctx context.Context, linked map[string]bool, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// A repeated visit still costs work, even when the output is deduplicated.
	if b.visits == maxFindingVisits {
		return fmt.Errorf("%w: findings exceed %d visits", ErrBudgetExceeded, maxFindingVisits)
	}
	b.visits++
	if !linked[id] {
		if len(id) > maxFindingIDBytes-b.bytes {
			return fmt.Errorf("%w: finding IDs exceed %d bytes", ErrBudgetExceeded, maxFindingIDBytes)
		}
		b.bytes += len(id)
		linked[id] = true
	}
	return nil
}
