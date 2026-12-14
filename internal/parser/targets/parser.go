package targets

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	base "github.com/3fsrf/3fs-reliability-fabric/internal/parser"
)

const Version = "3fs-main-e23f2af-list-targets-v1"

type Parser struct{ ObservedAt time.Time }

func (p Parser) Parse(ctx context.Context, r io.Reader, accept func(model.Target) error) error {
	table, err := base.NewTable(r)
	if err != nil {
		return err
	}
	want := []string{"TargetId", "ChainId", "Role", "PublicState", "LocalState", "NodeId", "DiskIndex", "UsedSize"}
	if len(table.Header()) != len(want) {
		return fmt.Errorf("unsupported list-targets header")
	}
	for i := range want {
		if table.Header()[i] != want[i] {
			return fmt.Errorf("unsupported list-targets column %q", table.Header()[i])
		}
	}
	seen := map[string]model.Target{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, err := table.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if len(row) != 8 {
			return fmt.Errorf("target row has %d columns", len(row))
		}
		var disk *int64
		if row[6] != "N/A" {
			index, err := strconv.ParseUint(row[6], 10, 32)
			if err != nil {
				return fmt.Errorf("target %s disk index: %w", row[0], err)
			}
			value := int64(index)
			disk = &value
		}
		used, err := strconv.ParseUint(row[7], 10, 64)
		if err != nil {
			return fmt.Errorf("target %s used size: %w", row[0], err)
		}
		nodeID := row[5]
		if nodeID == "N/A" {
			nodeID = ""
		}
		target := model.Target{ID: row[0], NodeID: nodeID, DiskIndex: disk, RawPublicState: row[3], RawLocalState: row[4], State: model.NormalizeState(row[3]), UsedSizeBytes: &used, Quality: model.DataQuality{Source: "admin_cli/list-targets", ObservedAt: p.ObservedAt, Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}}
		if previous, ok := seen[target.ID]; ok {
			diskChanged := (previous.DiskIndex == nil) != (disk == nil) || disk != nil && *previous.DiskIndex != *disk
			if diskChanged || previous.NodeID != target.NodeID || previous.RawPublicState != target.RawPublicState || previous.RawLocalState != target.RawLocalState {
				return fmt.Errorf("conflicting rows for target %s", target.ID)
			}
			continue
		}
		seen[target.ID] = target
		if err := accept(target); err != nil {
			return err
		}
	}
}
