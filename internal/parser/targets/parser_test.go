package targets

import (
	"fmt"
	"strings"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestDiskMappingConsistency(t *testing.T) {
	const header = "TargetId  ChainId  Role  PublicState  LocalState  NodeId  DiskIndex  UsedSize\n"
	const row = "101       9        HEAD  SERVING      UPTODATE    1       %-11s12\n"
	for _, tc := range []struct {
		first, second string
		valid         bool
	}{
		{"0", "0", true}, {"N/A", "N/A", true}, {"0", "N/A", false}, {"0", "1", false}, {"-1", "-1", false}, {"4294967296", "4294967296", false}, {"4294967295", "4294967295", true},
	} {
		count := 0
		err := (Parser{}).Parse(t.Context(), strings.NewReader(header+fmt.Sprintf(row, tc.first)+fmt.Sprintf(row, tc.second)), func(model.Target) error { count++; return nil })
		if (err == nil) != tc.valid || err == nil && count != 1 {
			t.Errorf("%s to %s: %d, %v", tc.first, tc.second, count, err)
		}
	}
}
