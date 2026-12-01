-- Monthly trips, revenue, average fare and average tip
trips = LOAD '$INPUT' USING PigStorage(',') AS (pickup_ts:chararray, hr:int, dow:int, mon:int, pu:int, dloc:int, pay:int, pax:int, dist:double, dur:double, fare:double, tip:double, tolls:double, total:double);
g = GROUP trips BY mon;
r = FOREACH g GENERATE group AS mon, COUNT(trips) AS n_trips, SUM(trips.total) AS revenue, AVG(trips.fare) AS avg_fare, AVG(trips.tip) AS avg_tip;
o = ORDER r BY mon;
STORE o INTO '$OUT' USING PigStorage('\t');
