package chaintables

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	base "github.com/3fsrf/3fs-reliability-fabric/internal/parser"
)

type Parser struct{ ObservedAt time.Time }

func (p Parser) Parse(ctx context.Context, r io.Reader, accept func(model.ChainTable, []int) error) error {
	table, err := base.NewTable(r)
	if err != nil {
		return err
	}
	want := []string{"ChainTableId", "ChainTableVersion", "ChainCount", "ReplicaCount", "Desc"}
	if len(table.Header()) != len(want) {
		return fmt.Errorf("unsupported list-chain-tables header")
	}
	for i := range want {
		if table.Header()[i] != want[i] {
			return fmt.Errorf("unsupported list-chain-tables column %q", table.Header()[i])
		}
	}
	for {
		row, err := table.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Both CLI selector arguments are unsigned 32-bit decimal values.
		for _, selector := range row[:2] {
			value, err := strconv.ParseUint(selector, 10, 32)
			if err != nil || strconv.FormatUint(value, 10) != selector {
				return fmt.Errorf("invalid chain table selector")
			}
		}
		version := row[1]
		count, err := strconv.Atoi(row[2])
		if err != nil || count <= 0 {
			return fmt.Errorf("chain table %s has invalid chain count", row[0])
		}
		var replicas []int
		for _, part := range strings.Split(row[3], "/") {
			n, err := strconv.ParseUint(part, 10, 32)
			if err != nil || n == 0 || len(replicas) > 0 && int(n) <= replicas[len(replicas)-1] {
				return fmt.Errorf("invalid replica count set")
			}
			replicas = append(replicas, int(n))
		}
		value := model.ChainTable{ExpectedChains: count, ID: row[0], Version: version, Quality: model.DataQuality{Source: "admin_cli/list-chain-tables", ObservedAt: p.ObservedAt, Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}}
		if err := accept(value, replicas); err != nil {
			return err
		}
	}
}
