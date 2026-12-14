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

func TestRejectInvalidPreferredOrder(t *testing.T) {
	h := fmt.Sprintf("%-9s%-14s%-14s%-10s%-17s%s\n", "ChainId", "ReferencedBy", "ChainVersion", "Status", "PreferredOrder", "Target")
	for _, ids := range []string{"[3", "3]", "[3,3]", "[4]", "[3,]"} {
		row := fmt.Sprintf("%-9s%-14s%-14s%-10s%-17s%s", "1", "1", "1", "SERVING", ids, "3(SERVING-UPTODATE)")
		if err := (Parser{}).Parse(t.Context(), strings.NewReader(h+row), func(Row) error { return nil }); err == nil {
			t.Errorf("accepted %q", ids)
		}
	}
}
