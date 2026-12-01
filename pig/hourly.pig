-- Trips and revenue per pickup hour
trips = LOAD '$INPUT' USING PigStorage(',') AS (pickup_ts:chararray, hr:int, dow:int, mon:int, pu:int, dloc:int, pay:int, pax:int, dist:double, dur:double, fare:double, tip:double, tolls:double, total:double);
g = GROUP trips BY hr;
r = FOREACH g GENERATE group AS hr, COUNT(trips) AS n_trips, SUM(trips.total) AS revenue;
o = ORDER r BY hr;
STORE o INTO '$OUT' USING PigStorage('\t');
