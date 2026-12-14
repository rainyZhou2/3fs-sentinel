package command

import "testing"

func TestSelector(t *testing.T) {
	for _, s := range []string{"-1", "4294967296", "01", "1 -v 3", "1;", ""} {
		if _, err := fixedCommand("list-chains", s, "2"); err == nil {
			t.Errorf("accepted %q", s)
		}
	}
	if _, err := fixedCommand("update", "", ""); err == nil {
		t.Fatal("accepted write")
	}
}
