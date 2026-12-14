package chains

import (
	"context"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	base "github.com/3fsrf/3fs-reliability-fabric/internal/parser"
)

const Version = "3fs-main-e23f2af-list-chains-v1"

var targetPattern = regexp.MustCompile(`^([0-9]+)\(([A-Za-z0-9_]+)-([A-Za-z0-9_]+)\)$`)

type Row struct {
	Chain        model.Chain
	Targets      []model.Target
	TableID      string
	TableVersion string
}
type Parser struct{ ObservedAt time.Time }

func (p Parser) Parse(ctx context.Context, r io.Reader, accept func(Row) error) error {
	table, err := base.NewTable(r)
	if err != nil {
		return err
	}
	header := table.Header()
	if len(header) < 6 {
		return fmt.Errorf("list-chains output has too few columns")
	}
	perTable := header[1] == "ChainTable"
	if !perTable && header[1] != "ReferencedBy" {
		return fmt.Errorf("unsupported chain reference column %q", header[1])
	}
	base := 4
	if perTable {
		base = 5
		if len(header) < 7 || header[2] != "ChainTableVersion" {
			return fmt.Errorf("unsupported chain table version header")
		}
	}
	if header[0] != "ChainId" || header[base-2] != "ChainVersion" || header[base-1] != "Status" || header[base] != "PreferredOrder" {
		return fmt.Errorf("unsupported list-chains header")
	}
	for i := base + 1; i < len(header); i++ {
		if header[i] != "Target" {
			return fmt.Errorf("unsupported target column %q", header[i])
		}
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
		if len(row) != len(header) {
			return fmt.Errorf("chain row width mismatch")
		}
		version, err := model.CanonicalVersion(row[base-2])
		if err != nil {
			return fmt.Errorf("chain %s: %w", row[0], err)
		}
		result := Row{Chain: model.Chain{ID: row[0], Version: version, ChunkLevelVerified: false, Quality: model.DataQuality{Source: "admin_cli/list-chains", ObservedAt: p.ObservedAt, Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}}}
		if perTable {
			result.TableID, result.TableVersion = row[1], row[2]
			if _, err := model.CanonicalVersion(result.TableVersion); err != nil {
				return err
			}
		}
		for _, cell := range row[base+1:] {
			if cell == "" {
				continue
			}
			match := targetPattern.FindStringSubmatch(cell)
			if match == nil {
				return fmt.Errorf("chain %s has malformed target cell %q", row[0], cell)
			}
			result.Chain.OrderedTargetIDs = append(result.Chain.OrderedTargetIDs, match[1])
			result.Targets = append(result.Targets, model.Target{ID: match[1], RawPublicState: match[2], RawLocalState: match[3], State: model.NormalizeState(match[2]), Quality: model.DataQuality{Source: "admin_cli/list-chains", ObservedAt: p.ObservedAt, Complete: true, Confidence: "TopologyDerived", MappingVersion: model.StateMappingV1}})
		}
		if len(result.Chain.OrderedTargetIDs) == 0 {
			return fmt.Errorf("chain %s has no targets", row[0])
		}
		result.Chain.PreferredTargetIDs, err = parseIDs(row[base], result.Chain.OrderedTargetIDs)
		if err != nil {
			return fmt.Errorf("chain %s: %w", row[0], err)
		}
		if err := accept(result); err != nil {
			return err
		}
	}
}

func parseIDs(value string, targets []string) ([]string, error) {
	if value == "[]" || value == "N/A" {
		return nil, nil
	}
	if !strings.HasPrefix(value, "[") || !strings.HasSuffix(value, "]") {
		return nil, fmt.Errorf("malformed preferred order")
	}
	ids := strings.Split(value[1:len(value)-1], ",")
	if len(ids) > len(targets) {
		return nil, fmt.Errorf("too many preferred targets")
	}
	for i, id := range ids {
		if !slices.Contains(targets, id) || slices.Contains(ids[:i], id) {
			return nil, fmt.Errorf("unknown or repeated preferred target")
		}
	}
	return ids, nil
}
