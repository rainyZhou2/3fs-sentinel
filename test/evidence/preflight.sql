-- Estimate native index pruning without assuming any tag pruning.
EXPLAIN ESTIMATE
SELECT TIMESTAMP, metricName, tag, toJSONString(tuple(host, instance, mount_name, io, uid, pod, thread, statusCode)), val
FROM 3fs.counters
WHERE metricName IN ({read_metric:String}, {write_metric:String})
  AND TIMESTAMP >= toDateTime({start:UInt32}, 'UTC')
  AND TIMESTAMP < toDateTime({end:UInt32}, 'UTC')
ORDER BY metricName, host, pod, instance, TIMESTAMP
SETTINGS max_execution_time=10, max_memory_usage=268435456, max_threads=2, readonly=1;
