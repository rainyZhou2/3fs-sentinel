package chains

import (
	"fmt"
	"strings"
	"testing"
)

func TestVariableWidth(t *testing.T) {
	h := fmt.Sprintf("%-9s%-14s%-14s%-10s%-17s%-25s%-25s%s\n", "ChainId", "ReferencedBy", "ChainVersion", "Status", "PreferredOrder", "Target", "Target", "Target")
	row := fmt.Sprintf("%-9s%-14s%-14s%-10s%-17s%s", "1", "[2]", "1", "SERVING", "[3]", "3(SERVING-UPTODATE)")
	for _, line := range []string{row, row[:len(row)-1], row[:12]} {
		count := 0
		err := (Parser{}).Parse(t.Context(), strings.NewReader(h+line), func(r Row) error { count += len(r.Targets); return nil })
		if (err == nil) != (line == row) || line == row && count != 1 {
			t.Errorf("line %q count %d err %v", line, count, err)
		}
	}
}
