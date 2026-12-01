#!/usr/bin/env python3
"""Benchmark hourly and top-zone tasks across Hadoop, Pig and Spark."""
import time
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from pyspark.sql import functions as F
from taxi_common import *

zones_pd=load_zones(); timings=load_timings()
for tool, keys in [('MapReduce',['hourly','zones']),('Pig',['hourly','topzones'])]:
    missing=[key for key in keys if key not in timings.get(tool,{})]
    if missing:
        raise SystemExit(f'Missing {tool} timings {missing}. Run 01_hadoop_mapreduce.py and 02_apache_pig.py first.')
spark=start_spark('BD_Taxi_Performance_Benchmark')
try:
    df=read_clean_spark(spark); zones=spark.createDataFrame(zones_pd)
    def spark_hourly():
        return df.groupBy('hr').agg(F.count('*'),F.sum('total')).orderBy('hr').collect()
    def spark_topzones():
        return (df.groupBy('pu').count().join(F.broadcast(zones),F.col('pu')==F.col('zid'))
            .orderBy(F.desc('count')).limit(10).collect())
    for key,fn in [('hourly',spark_hourly),('topzones',spark_topzones)]:
        t0=time.time(); fn(); timings['Spark'][key]=round(time.time()-t0,3)
finally: spark.stop()
save_timings(timings)

def loc(path):
    path=Path(path)
    if not path.exists(): return 0
    return sum(1 for line in path.open(encoding='utf-8') if line.strip() and not line.lstrip().startswith(('#','--')))
mr_loc=loc(MR/'mapper.py')+loc(MR/'reducer.py')
benchmark=pd.DataFrame({
 'Tool':['Hadoop MapReduce','Apache Pig','Apache Spark'],
 'Task 1: hourly (s)':[timings['MapReduce']['hourly'],timings['Pig']['hourly'],timings['Spark']['hourly']],
 'Task 2: top zones (s)':[timings['MapReduce']['zones'],timings['Pig']['topzones'],timings['Spark']['topzones']],
 'Lines of code (task 1)':[mr_loc,loc(PIG/'hourly.pig'),3],
 'Language':['Python (Hadoop Streaming)','Pig Latin','Python (PySpark)']}).round(3)
show_table(benchmark,'PERFORMANCE COMPARISON — MAPREDUCE VS PIG VS SPARK'); save_table('benchmark',benchmark)
fig,ax=plt.subplots(figsize=(9,5))
benchmark.set_index('Tool')[['Task 1: hourly (s)','Task 2: top zones (s)']].plot(kind='bar',ax=ax)
ax.set_title('Execution time: MapReduce vs Pig vs Spark'); ax.set_ylabel('Seconds (lower is better)'); ax.tick_params(axis='x',rotation=0)
fig.tight_layout(); path=CHARTS/'14_performance.png'; fig.savefig(path,dpi=160,bbox_inches='tight'); plt.close(fig)
print('Saved performance chart:',path)
# Refresh the HTML gallery so the performance chart appears alongside the 13 main charts.
items=sorted(CHARTS.glob('*.png'))
gallery=['<!doctype html><html><head><meta charset=\"utf-8\"><title>NYC Taxi Analytics Charts</title>',
 '<style>body{font-family:Arial,sans-serif;margin:24px;background:#f7f7f7}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(440px,1fr));gap:18px}.card{background:white;padding:12px;border-radius:8px;box-shadow:0 1px 5px #ccc}.card img{width:100%;height:auto}</style></head><body>',
 '<h1>NYC Taxi Analytics — Charts</h1><div class=\"grid\">']
for item in items:
    gallery.append(f'<div class=\"card\"><h2>{item.stem}</h2><a href=\"{item.name}\"><img src=\"{item.name}\" alt=\"{item.stem}\"></a></div>')
gallery.append('</div></body></html>')
(CHARTS/'index.html').write_text('\n'.join(gallery),encoding='utf-8')
print('Updated chart gallery:',CHARTS/'index.html')
