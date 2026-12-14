package snapshot

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSortJSONL(t *testing.T) {
	for _, size := range []int{17, externalSortRows + 7} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			rows := make([]int, size)
			for i := range rows {
				rows[i] = size - i
			}
			path := filepath.Join(t.TempDir(), "rows")
			n, err := WriteSortedJSONL(path, rows, func(a, b int) bool { return a < b })
			if err != nil || n != uint64(size) || rows[0] != size {
				t.Fatalf("sort failed: %d %v", n, err)
			}
			f, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			s := bufio.NewScanner(f)
			for i := 1; i <= size; i++ {
				if !s.Scan() || s.Text() != fmt.Sprint(i) {
					t.Fatalf("row %d: %s, %v", i, s.Text(), s.Err())
				}
			}
			if s.Scan() || s.Err() != nil {
				t.Fatalf("unexpected data: %v", s.Err())
			}
		})
	}
}

func TestRejectLargeDirectRecord(t *testing.T) {
	_, err := WriteSortedJSONL(filepath.Join(t.TempDir(), "rows"), []string{strings.Repeat("x", MaxRecordBytes)}, func(a, b string) bool { return a < b })
	if err == nil {
		t.Fatal("oversized record accepted")
	}
}
