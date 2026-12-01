-- Weekday vs weekend demand by hour
trips = LOAD '$INPUT' USING PigStorage(',') AS (pickup_ts:chararray, hr:int, dow:int, mon:int, pu:int, dloc:int, pay:int, pax:int, dist:double, dur:double, fare:double, tip:double, tolls:double, total:double);
t2 = FOREACH trips GENERATE (dow == 1 OR dow == 7 ? 'Weekend' : 'Weekday') AS daytype, hr, total, dist;
g = GROUP t2 BY (daytype, hr);
r = FOREACH g GENERATE FLATTEN(group) AS (daytype, hr), COUNT(t2) AS n_trips, SUM(t2.total) AS revenue, AVG(t2.dist) AS avg_dist;
o = ORDER r BY daytype, hr;
STORE o INTO '$OUT' USING PigStorage('\t');
