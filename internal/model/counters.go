package model

const TargetIOQuery = "target-io-v2"

// The original query did not require exact endpoints or a bound inventory.
// Keep old snapshots readable without treating these rows as exact evidence.
func (m TargetMetrics) ClickHouseCounter() bool {
	return m.Quality.Source == "clickhouse" && m.QueryID == TargetIOQuery && m.SchemaVersion == "3fs-counters-v1" &&
		m.Aggregation == "counter_delta_per_second_sum" && fingerprintPattern.MatchString(m.Quality.RawReference)
}

func (m TargetMetrics) comparableCounters() bool {
	if m.Quality.Source != "clickhouse" {
		return true
	}
	return m.ClickHouseCounter() || m.QueryID == "sum-chain-io-v1" && m.ChainID == "" && fingerprintPattern.MatchString(m.Quality.RawReference)
}
