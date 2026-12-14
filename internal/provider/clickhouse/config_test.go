package clickhouse

import "testing"

func TestRejectConfiguration(t *testing.T) {
	for _, s := range []string{`{}`, `{"readMetric":"x","writeMetric":"x","targetAliases":{"t":"a"}}`, `{"readMetric":"r","writeMetric":"w","targetAliases":{"t":"a"},"maxRows":18446744073709551615}`, `{"window":-1}`, `{} {}`} {
		if _, err := LoadConfig([]byte(s), "test"); err == nil {
			t.Errorf("accepted %s", s)
		}
	}
}
