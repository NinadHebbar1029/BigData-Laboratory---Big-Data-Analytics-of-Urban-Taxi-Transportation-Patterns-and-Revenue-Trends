#!/usr/bin/env python3
"""Run the six Hadoop Streaming MapReduce analyses from the fixed project."""
import os, re, shutil, subprocess, sys, time
from pathlib import Path
import pandas as pd
from taxi_common import *

require_inputs()
zones_pd = load_zones()
MR.mkdir(parents=True, exist_ok=True)
mapper = r'''#!/usr/bin/env python3
import sys
key_idx = [int(k) for k in sys.argv[1].split(',')]
val_idx = sys.argv[2].split(',')
for line in sys.stdin:
    f = line.rstrip('\n').split(',')
    if len(f) < 14:
        continue
    try:
        key = '|'.join(f[k] for k in key_idx)
        vals = ['1' if v == 'ONE' else f[int(v)] for v in val_idx]
        print(key + '\t' + ','.join(vals))
    except (ValueError, IndexError):
        continue
'''
reducer = r'''#!/usr/bin/env python3
import sys
def fmt(x):
    return str(int(x)) if x == int(x) else str(round(x, 2))
current, sums = None, None
for line in sys.stdin:
    key, val = line.rstrip('\n').split('\t', 1)
    nums = [float(v) for v in val.split(',')]
    if key != current:
        if current is not None:
            print(current + '\t' + ','.join(fmt(s) for s in sums))
        current, sums = key, [0.0] * len(nums)
    for i, n in enumerate(nums): sums[i] += n
if current is not None:
    print(current + '\t' + ','.join(fmt(s) for s in sums))
'''
(MR / 'mapper.py').write_text(mapper); (MR / 'reducer.py').write_text(reducer)
os.chmod(MR / 'mapper.py', 0o755); os.chmod(MR / 'reducer.py', 0o755)

timings = load_timings()

def run_mr(name, key_cols, val_cols, col_names):
    out = OUT / f'mr_{name}'
    shutil.rmtree(out, ignore_errors=True)
    cmd = ['hadoop', 'jar', locate_streaming_jar(),
        '-D', 'mapreduce.framework.name=local', '-D', 'mapreduce.job.reduces=1',
        '-D', f'mapreduce.job.name=taxi_{name}',
        '-input', f'file://{CLEAN_DIR}', '-output', f'file://{out}',
        '-mapper', f'python3 {MR / "mapper.py"} {key_cols} {val_cols}',
        '-combiner', f'python3 {MR / "reducer.py"}',
        '-reducer', f'python3 {MR / "reducer.py"}']
    t0 = time.time(); result = subprocess.run(cmd, capture_output=True, text=True)
    elapsed = time.time() - t0
    part = out / 'part-00000'
    if result.returncode or not part.exists():
        print(result.stdout[-3000:]); print(result.stderr[-5000:])
        raise RuntimeError(f'Hadoop MapReduce job {name} failed; see output above.')
    for line in result.stderr.splitlines():
        if re.search(r'Map input records|Map output records|Reduce input groups|Reduce output records|Combine input records', line):
            print('   ', line.strip().split('INFO mapred.')[-1])
    rows = []
    with part.open() as stream:
        for line in stream:
            key, value = line.rstrip('\n').split('\t', 1)
            rows.append([key] + value.split(','))
    frame = pd.DataFrame(rows, columns=col_names)
    timings['MapReduce'][name] = round(elapsed, 3)
    print(f"MapReduce job '{name}' finished in {elapsed:.1f}s -> {len(frame)} output rows")
    return frame

# 1. Hourly trip count and revenue
hourly = run_mr('hourly', '1', 'ONE,13', ['hr','trips','revenue']).apply(pd.to_numeric).sort_values('hr')
show_table(hourly, 'HADOOP MAPREDUCE 1 — HOURLY TRIPS AND REVENUE'); save_table('mr_hourly', hourly)
# 2. Payment type
payment = run_mr('payment', '6', 'ONE,13,11', ['pay','trips','revenue','tips']).apply(pd.to_numeric).sort_values('pay')
payment['method'] = payment['pay'].map(PAY); show_table(payment, 'HADOOP MAPREDUCE 2 — PAYMENT TYPE'); save_table('mr_payment', payment)
# 3. Top pickup zones
zones = run_mr('zones', '4', 'ONE,13', ['zid','trips','revenue']).apply(pd.to_numeric)
top = zones.sort_values('trips', ascending=False).head(10).merge(zones_pd, on='zid')[['zone','borough','trips','revenue']]
show_table(top, 'HADOOP MAPREDUCE 3 — TOP 10 PICKUP ZONES'); save_table('mr_top_zones', top)
# 4. Monthly summary
monthly = run_mr('monthly', '3', 'ONE,13,8', ['mon','trips','revenue','miles']).apply(pd.to_numeric).sort_values('mon')
show_table(monthly, 'HADOOP MAPREDUCE 4 — MONTHLY TRIPS, REVENUE AND DISTANCE'); save_table('mr_monthly', monthly)
# 5. Day of week
try:
    dow = run_mr('dow', '2', 'ONE,13', ['dow','trips','revenue']).apply(pd.to_numeric).sort_values('dow')
    dow['day'] = dow['dow'].map(DOW); show_table(dow, 'HADOOP MAPREDUCE 5 — DAY OF WEEK'); save_table('mr_dow', dow)
except Exception as exc: print('MapReduce Job 5 failed:', exc)
# 6. Busiest routes
try:
    routes = run_mr('routes', '4,5', 'ONE', ['route','trips'])
    routes['trips'] = pd.to_numeric(routes['trips']); routes = routes.sort_values('trips', ascending=False).head(10)
    routes[['pu','dloc']] = routes['route'].str.split('|', expand=True).astype(int)
    routes = (routes.merge(zones_pd[['zid','zone']].rename(columns={'zid':'pu','zone':'pickup_zone'}), on='pu')
        .merge(zones_pd[['zid','zone']].rename(columns={'zid':'dloc','zone':'dropoff_zone'}), on='dloc')
        .sort_values('trips', ascending=False)[['pickup_zone','dropoff_zone','trips']])
    show_table(routes, 'HADOOP MAPREDUCE 6 — BUSIEST ROUTES'); save_table('mr_routes', routes)
except Exception as exc: print('MapReduce Job 6 failed:', exc)

save_timings(timings)
print('\nHadoop MapReduce stage complete. Results: ', RESULTS)
