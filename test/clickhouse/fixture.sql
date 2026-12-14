INSERT INTO `3fs`.counters (TIMESTAMP,metricName,tag,instance,val)
WITH intDiv(number,14) AS position_id,
     number % 7 AS sample,
     intDiv(number,7) % 2 AS direction
SELECT toDateTime64('2026-01-01 00:00:00',3,'UTC') + toIntervalSecond(10*sample),
       if(direction=0,'reads','writes'), concat('tag-',toString(position_id)), 'one',
       100 + 10*sample*(1+position_id%7)*(1+direction)
FROM numbers(286734);

INSERT INTO `3fs`.counters (TIMESTAMP,metricName,tag,instance,val)
WITH number % 7 AS sample, intDiv(number,7) AS direction
SELECT toDateTime64('2026-01-01 00:00:00',3,'UTC') + toIntervalSecond(10*sample),
       if(direction=0,'reads','writes'), name, 'one',
       multiIf(name='burst',if(sample=6,1800*(1+direction),0),name='zero', 5, name='reset' AND sample=3, 0, 10*sample*(1+direction))
FROM numbers(14) AS ticks
CROSS JOIN (SELECT arrayJoin(['lost-instance','missing-first','missing-last','burst','gap','duplicate','reset','missing-write','lost-instance-write','zero','quote\'tag','instance-a','instance-b']) AS name) AS cases
WHERE NOT(name='missing-first' AND sample=0) AND NOT(name='missing-last' AND sample=6)
  AND NOT(name='gap' AND sample=3) AND NOT(name='missing-write' AND direction=1);

INSERT INTO `3fs`.counters (TIMESTAMP,metricName,tag,instance,val) VALUES
    ('2026-01-01 00:00:30','reads','duplicate','one',30),
    ('2026-01-01 00:00:30','writes','duplicate','one',60),
    ('2026-01-01 00:01:01','reads','tag-0','one',0),
    ('2025-12-31 23:59:59','reads','tag-0','one',900);

INSERT INTO `3fs`.counters (TIMESTAMP,metricName,tag,instance,val)
SELECT TIMESTAMP, metricName, tag, 'two', val + 500
FROM `3fs`.counters
WHERE tag='instance-a' OR (tag='lost-instance-write' AND metricName='reads');
