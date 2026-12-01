-- Top 10 busiest routes
trips = LOAD '$INPUT' USING PigStorage(',') AS (pickup_ts:chararray, hr:int, dow:int, mon:int, pu:int, dloc:int, pay:int, pax:int, dist:double, dur:double, fare:double, tip:double, tolls:double, total:double);
g = GROUP trips BY (pu, dloc);
r = FOREACH g GENERATE FLATTEN(group) AS (pu, dloc), COUNT(trips) AS n_trips, AVG(trips.fare) AS avg_fare;
o = ORDER r BY n_trips DESC;
t = LIMIT o 10;
STORE t INTO '$OUT' USING PigStorage('\t');
