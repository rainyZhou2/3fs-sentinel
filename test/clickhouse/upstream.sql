-- deepseek-ai/3FS e23f2af deploy/sql/3fs-monitor.sql, without the TTL so
-- the fixed historical window survives background merges in the test.
CREATE DATABASE 3fs;
CREATE TABLE 3fs.counters (
    TIMESTAMP DateTime CODEC(DoubleDelta),
    metricName LowCardinality(String) CODEC(ZSTD(1)),
    host LowCardinality(String) CODEC(ZSTD(1)),
    tag LowCardinality(String) CODEC(ZSTD(1)),
    val Int64 CODEC(ZSTD(1)),
    mount_name LowCardinality(String) CODEC(ZSTD(1)),
    instance String CODEC(ZSTD(1)),
    io LowCardinality(String) CODEC(ZSTD(1)),
    uid LowCardinality(String) CODEC(ZSTD(1)),
    pod String CODEC(ZSTD(1)),
    thread LowCardinality(String) CODEC(ZSTD(1)),
    statusCode LowCardinality(String) CODEC(ZSTD(1))
)
ENGINE = MergeTree
PRIMARY KEY (metricName, host, pod, instance, TIMESTAMP)
PARTITION BY toDate(TIMESTAMP)
ORDER BY (metricName, host, pod, instance, TIMESTAMP)
SETTINGS index_granularity = 8192;
