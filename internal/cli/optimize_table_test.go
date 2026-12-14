package cli

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/optimizer"
)

func TestOptimizeTableCLI(t *testing.T) {
	dir, _ := cliSnapshot(t, time.Now())
	out := runCLI(t, 0, "optimize-table", "table1", "--input", dir, "--version", "1")
	var result optimizer.Result
	if err := json.Unmarshal(out, &result); err != nil || result.TableID != "table1" || result.Improved || result.Selected != nil {
		t.Fatalf("unexpected optimization %v", err)
	}
	runCLI(t, 2, "optimize-table", "table1", "--input", dir, "--version", "2")
	runCLI(t, 2, "optimize-table", "table1", "--input", dir, "--version", "1", "--max-evaluations", "0")
	runCLI(t, 3, "optimize-table", "table1", "--input", t.TempDir(), "--version", "1")
}
