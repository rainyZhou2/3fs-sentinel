CREATE DATABASE `3fs`;
CREATE TABLE `3fs`.counters
(
    TIMESTAMP DateTime64(3,'UTC'),
    metricName String,
    tag String,
    host String,
    instance String,
    mount_name String,
    io String,
    uid String,
    pod String,
    thread String,
    statusCode String,
    val Int64
)
ENGINE = MergeTree
ORDER BY (tag, metricName, TIMESTAMP)
SETTINGS index_granularity = 256;
