INSERT INTO `3fs`.counters (TIMESTAMP,metricName,tag,instance,val)
WITH intDiv(number,60) AS position_id,
     number % 30 AS sample,
     intDiv(number,30) % 2 AS direction
SELECT toDateTime64('2025-12-31 23:31:00',3,'UTC') + toIntervalMinute(sample),
       if(direction=0,'reads','writes'), concat('tag-',toString(position_id)), 'one',
       100 + 60*sample*(1+position_id%7)*(1+direction)
FROM numbers(18000000)
SETTINGS max_threads=2, max_insert_threads=1;
