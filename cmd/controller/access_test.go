package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestConsoleCredentials(t *testing.T) {
	d := t.TempDir()
	write := func(id string, c byte) string {
		name := filepath.Join(d, id)
		if err := os.WriteFile(name, bytes.Repeat([]byte{c}, 32), 0600); err != nil {
			t.Fatal(err)
		}
		return name
	}
	operator := bytes.Repeat([]byte{'o'}, 32)
	approval := bytes.Repeat([]byte{'a'}, 32)
	view, summary := write("v", 'v'), write("s", 's')
	for _, tc := range []struct {
		enabled                bool
		cluster, view, summary string
		valid                  bool
	}{
		{true, "east", view, summary, true}, {true, "east", view, "", true}, {true, "east", "", summary, true},
		{false, "east", view, summary, false}, {true, "", view, summary, false}, {true, "east", view, view, false},
		{true, "east", view, write("a", 'a'), false}, {true, "east", write("o", 'o'), summary, false},
	} {
		_, err := consoleAccess(tc.enabled, false, tc.cluster, tc.view, tc.summary, operator, approval)
		if tc.valid != (err == nil) {
			t.Fatal("unexpected credential decision", tc, err)
		}
	}
}
