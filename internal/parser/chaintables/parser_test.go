package chaintables

import (
	"fmt"
	"strings"
	"testing"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func TestTableSelectorRange(t *testing.T) {
	for _, tc := range [][2]string{{"01", "1"}, {"1", "4294967296"}, {"4294967296", "1"}, {"", "2"}, {"1", "-1"}} {
		data := "ChainTableId  ChainTableVersion  ChainCount  ReplicaCount  Desc\n" + fmt.Sprintf("%-14s%-19s1           2             fixture\n", tc[0], tc[1])
		if err := (Parser{}).Parse(t.Context(), strings.NewReader(data), func(model.ChainTable, []int) error { return nil }); err == nil {
			t.Errorf("accepted %v", tc)
		}
	}
}
