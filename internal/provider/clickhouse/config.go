package clickhouse

import (
	"fmt"
	strict "sigs.k8s.io/json"
	"strings"
	"time"
)

type FileConfig struct {
	MaxGap        time.Duration     `json:"maxGap"`
	ReadMetric    string            `json:"readMetric"`
	WriteMetric   string            `json:"writeMetric"`
	TargetAliases map[string]string `json:"targetAliases"`
	TagChains     map[string]string `json:"tagChains,omitempty"`
	TargetChains  map[string]string `json:"targetChains,omitempty"`
	Window        time.Duration     `json:"window"`
	MaxRows       uint64            `json:"maxRows"`
	Timeout       time.Duration     `json:"timeout"`
	MaxConcurrent int               `json:"maxConcurrent"`
}

func LoadConfig(data []byte, dsn string) (Config, error) {
	var value FileConfig
	if issues, err := strict.UnmarshalStrict(data, &value); err != nil || len(issues) != 0 {
		return Config{}, fmt.Errorf("invalid ClickHouse configuration")
	}
	if dsn == "" {
		return Config{}, fmt.Errorf("ClickHouse DSN secret is empty")
	}
	cfg := Config{MaxGap: value.MaxGap, DSN: dsn, ReadMetric: value.ReadMetric, WriteMetric: value.WriteMetric, TargetAliases: value.TargetAliases, TargetChains: value.TargetChains, TagChains: value.TagChains, Window: value.Window, MaxRows: value.MaxRows, Timeout: value.Timeout, MaxConcurrent: value.MaxConcurrent}
	err := cfg.validate()
	return cfg, err
}

func (c *Config) validate() error {
	if c.DSN == "" || c.ReadMetric == "" || c.WriteMetric == "" || c.ReadMetric == c.WriteMetric || len(c.TargetAliases) == 0 || len(c.TargetAliases) > 100000 {
		return fmt.Errorf("distinct metric names, DSN and target aliases required")
	}
	if c.Timeout == 0 {
		c.Timeout = 20 * time.Second
	}
	if c.Window == 0 {
		c.Window = 30 * time.Minute
	}
	if c.MaxGap == 0 {
		c.MaxGap = min(time.Minute, c.Window/4)
	}
	if c.MaxRows == 0 {
		c.MaxRows = 1000000
	}
	if c.Timeout < time.Second || c.Timeout > 2*time.Minute || c.Window < 4*time.Second || c.Window > 24*time.Hour || c.MaxGap < time.Second || c.MaxGap > c.Window/2 || c.MaxRows > 1000000 || c.MaxConcurrent < 0 || c.MaxConcurrent > 16 {
		return fmt.Errorf("invalid ClickHouse query budget")
	}
	valid := func(s string) bool {
		return s != "" && len(s) <= 512 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n")
	}
	if !valid(c.ReadMetric) || !valid(c.WriteMetric) {
		return fmt.Errorf("invalid metric name")
	}
	targets := map[string]bool{}
	for tag, id := range c.TargetAliases {
		targets[id] = true
		if !valid(tag) || !valid(id) {
			return fmt.Errorf("invalid target mapping")
		}
	}
	for id, chain := range c.TargetChains {
		if !targets[id] || !valid(chain) {
			return fmt.Errorf("invalid target chain mapping")
		}
	}
	for tag, chain := range c.TagChains {
		id, ok := c.TargetAliases[tag]
		if !ok || !valid(chain) || c.TargetChains[id] != "" {
			return fmt.Errorf("invalid or ambiguous tag chain mapping")
		}
	}
	return nil
}
