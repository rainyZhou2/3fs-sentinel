package nodes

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

const Version = "3fs-main-e23f2af-list-nodes-v1"

type Parser struct{ ObservedAt time.Time }

func (p Parser) Parse(ctx context.Context, r io.Reader, accept func(model.ServiceNode) error) error {
	table, err := base.NewTable(r)
	if err != nil {
		return err
	}
	if err := requireNodesHeader(table.Header()); err != nil {
		return err
	}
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
		if len(row) != 9 {
			return fmt.Errorf("node row has %d columns", len(row))
		}
		pid, err := strconv.ParseInt(row[4], 10, 64)
		if err != nil {
			return fmt.Errorf("node %s PID: %w", row[0], err)
		}
		config := strings.SplitN(row[7], "(", 2)[0]
		if config == "N/A" {
			config = ""
		}
		if _, err := model.CanonicalVersion(config); config != "" && err != nil {
			return fmt.Errorf("node %s config version: %w", row[0], err)
		}
		heartbeat, err := parseTime(row[6])
		if err != nil {
			return fmt.Errorf("node %s heartbeat: %w", row[0], err)
		}
		node := model.ServiceNode{ID: row[0], Role: row[1], Status: row[2], Hostname: row[3], PID: pid, Tags: splitList(row[5]), LastHeartbeatAt: heartbeat, ConfigVersion: config, ReleaseVersion: row[8], Quality: quality(p.ObservedAt)}
		node.Quality.Complete = config != "" && row[7] == config+"(UPTODATE)"
		if err := accept(node); err != nil {
			return err
		}
	}
}

func requireNodesHeader(got []string) error {
	want := []string{"Id", "Type", "Status", "Hostname", "Pid", "Tags", "LastHeartbeatTime", "ConfigVersion", "ReleaseVersion"}
	if len(got) != len(want) {
		return fmt.Errorf("unsupported list-nodes header")
	}
	for i := range want {
		if got[i] != want[i] {
			return fmt.Errorf("unsupported list-nodes header column %q", got[i])
		}
	}
	return nil
}

func quality(observed time.Time) model.DataQuality {
	return model.DataQuality{Source: "admin_cli/list-nodes", ObservedAt: observed, Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}
}
func parseTime(value string) (time.Time, error) {
	if value == "N/A" {
		return time.Time{}, nil
	}
	for _, layout := range []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05Z07:00", time.RFC3339Nano} {
		if t, err := time.Parse(layout, value); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported timestamp %q", value)
}
func splitList(value string) []string {
	value = strings.TrimPrefix(strings.TrimSuffix(value, "]"), "[")
	if value == "" || value == "N/A" {
		return nil
	}
	return strings.Split(value, ",")
}
