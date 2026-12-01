-- Top 10 pickup zones
trips = LOAD '$INPUT' USING PigStorage(',') AS (pickup_ts:chararray, hr:int, dow:int, mon:int, pu:int, dloc:int, pay:int, pax:int, dist:double, dur:double, fare:double, tip:double, tolls:double, total:double);
zones = LOAD '$ZONES' USING PigStorage('\t') AS (zid:int, borough:chararray, zname:chararray, svc:chararray);
g = GROUP trips BY pu;
c = FOREACH g GENERATE group AS zid, COUNT(trips) AS n_trips, SUM(trips.total) AS revenue;
j = JOIN c BY zid, zones BY zid;
r = FOREACH j GENERATE zones::zname AS zone, zones::borough AS borough, c::n_trips AS n_trips, c::revenue AS revenue;
o = ORDER r BY n_trips DESC;
t = LIMIT o 10;
STORE t INTO '$OUT' USING PigStorage('\t');
