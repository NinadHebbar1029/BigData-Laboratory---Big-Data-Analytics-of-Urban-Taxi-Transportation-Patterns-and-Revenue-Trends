#!/usr/bin/env python3
"""Create and execute the five Apache Pig Latin analyses in local mode."""
import shutil, subprocess, time
import pandas as pd
from taxi_common import *

require_inputs(); zones_pd = load_zones(); PIG.mkdir(parents=True, exist_ok=True)
# The five Pig Latin programs are kept as separate .pig files for inspection.
common_load = "trips = LOAD '$INPUT' USING PigStorage(',') AS (pickup_ts:chararray, hr:int, dow:int, mon:int, pu:int, dloc:int, pay:int, pax:int, dist:double, dur:double, fare:double, tip:double, tolls:double, total:double);\n"
scripts = {
'hourly.pig': "-- Trips and revenue per pickup hour\n"+common_load+"g = GROUP trips BY hr;\nr = FOREACH g GENERATE group AS hr, COUNT(trips) AS n_trips, SUM(trips.total) AS revenue;\no = ORDER r BY hr;\nSTORE o INTO '$OUT' USING PigStorage('\\t');\n",
'topzones.pig': "-- Top 10 pickup zones\n"+common_load+"zones = LOAD '$ZONES' USING PigStorage('\\t') AS (zid:int, borough:chararray, zname:chararray, svc:chararray);\ng = GROUP trips BY pu;\nc = FOREACH g GENERATE group AS zid, COUNT(trips) AS n_trips, SUM(trips.total) AS revenue;\nj = JOIN c BY zid, zones BY zid;\nr = FOREACH j GENERATE zones::zname AS zone, zones::borough AS borough, c::n_trips AS n_trips, c::revenue AS revenue;\no = ORDER r BY n_trips DESC;\nt = LIMIT o 10;\nSTORE t INTO '$OUT' USING PigStorage('\\t');\n",
'monthly.pig': "-- Monthly trips, revenue, average fare and average tip\n"+common_load+"g = GROUP trips BY mon;\nr = FOREACH g GENERATE group AS mon, COUNT(trips) AS n_trips, SUM(trips.total) AS revenue, AVG(trips.fare) AS avg_fare, AVG(trips.tip) AS avg_tip;\no = ORDER r BY mon;\nSTORE o INTO '$OUT' USING PigStorage('\\t');\n",
'daytype.pig': "-- Weekday vs weekend demand by hour\n"+common_load+"t2 = FOREACH trips GENERATE (dow == 1 OR dow == 7 ? 'Weekend' : 'Weekday') AS daytype, hr, total, dist;\ng = GROUP t2 BY (daytype, hr);\nr = FOREACH g GENERATE FLATTEN(group) AS (daytype, hr), COUNT(t2) AS n_trips, SUM(t2.total) AS revenue, AVG(t2.dist) AS avg_dist;\no = ORDER r BY daytype, hr;\nSTORE o INTO '$OUT' USING PigStorage('\\t');\n",
'routes.pig': "-- Top 10 busiest routes\n"+common_load+"g = GROUP trips BY (pu, dloc);\nr = FOREACH g GENERATE FLATTEN(group) AS (pu, dloc), COUNT(trips) AS n_trips, AVG(trips.fare) AS avg_fare;\no = ORDER r BY n_trips DESC;\nt = LIMIT o 10;\nSTORE t INTO '$OUT' USING PigStorage('\\t');\n"
}
for filename, source in scripts.items(): (PIG / filename).write_text(source)

timings = load_timings()
def run_pig(script, name, columns):
    out = OUT / f'pig_{name}'; shutil.rmtree(out, ignore_errors=True)
    cmd = ['pig','-x','local','-l',str(PIG_LOGS / f'{name}.log')]
    for k,v in {'INPUT':str(CLEAN_DIR),'OUT':str(out),'ZONES':str(ZONES_DIR)}.items(): cmd += ['-param',f'{k}={v}']
    cmd.append(str(PIG / script)); t0=time.time()
    result = subprocess.run(cmd, env=pig_env(), capture_output=True, text=True)
    elapsed=time.time()-t0; parts=sorted(out.glob('part-*')) if out.exists() else []
    if result.returncode or not parts:
        print(result.stdout[-3000:]); print(result.stderr[-5000:]); raise RuntimeError(f'Pig job {script} failed.')
    frame=pd.concat([pd.read_csv(p,sep='\t',header=None,names=columns) for p in parts],ignore_index=True)
    timings['Pig'][name]=round(elapsed,3)
    print(f"Pig script '{script}' finished in {elapsed:.1f}s -> {len(frame)} output rows")
    return frame

hourly=run_pig('hourly.pig','hourly',['hr','trips','revenue']); show_table(hourly,'APACHE PIG 1 — HOURLY TRIPS AND REVENUE'); save_table('pig_hourly',hourly)
top=run_pig('topzones.pig','topzones',['zone','borough','trips','revenue']); show_table(top,'APACHE PIG 2 — TOP PICKUP ZONES'); save_table('pig_top_zones',top)
monthly=run_pig('monthly.pig','monthly',['mon','trips','revenue','avg_fare','avg_tip']); show_table(monthly,'APACHE PIG 3 — MONTHLY SUMMARY'); save_table('pig_monthly',monthly)
daytype=run_pig('daytype.pig','daytype',['daytype','hr','trips','revenue','avg_dist']); show_table(daytype.pivot(index='hr',columns='daytype',values='trips'),'APACHE PIG 4 — WEEKDAY VS WEEKEND BY HOUR'); save_table('pig_daytype',daytype)
routes=run_pig('routes.pig','routes',['pu','dloc','trips','avg_fare'])
routes=(routes.merge(zones_pd[['zid','zone']].rename(columns={'zid':'pu','zone':'pickup_zone'}),on='pu')
    .merge(zones_pd[['zid','zone']].rename(columns={'zid':'dloc','zone':'dropoff_zone'}),on='dloc')
    .sort_values('trips',ascending=False)[['pickup_zone','dropoff_zone','trips','avg_fare']])
show_table(routes,'APACHE PIG 5 — BUSIEST ROUTES'); save_table('pig_routes',routes)
save_timings(timings)
print('\nApache Pig stage complete. Results:',RESULTS)
