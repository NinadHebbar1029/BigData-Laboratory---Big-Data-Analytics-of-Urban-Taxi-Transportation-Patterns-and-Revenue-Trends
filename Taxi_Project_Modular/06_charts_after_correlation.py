#!/usr/bin/env python3
"""Generate the taxi-project charts separately, starting after the correlation matrix.
Run from WSL: python3 charts_after_correlation.py

This script recomputes chart inputs from ~/taxi_project/clean and zones_tsv, so it
can be run after the main analysis script has stopped at the plotting section.
Charts are saved as PNGs and assembled into an HTML gallery.
"""
import os, glob, sys, webbrowser
from pathlib import Path

import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from pyspark.sql import SparkSession, functions as F, Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

BASE = Path(os.path.expanduser(os.environ.get('TAXI_BASE', '~/taxi_project')))
CLEAN = BASE / 'clean'
ZONES = BASE / 'zones_tsv'
CHARTS = BASE / 'charts'
CHARTS.mkdir(parents=True, exist_ok=True)

if not list(CLEAN.glob('part-*')):
    sys.exit(f'ERROR: no cleaned CSV part files found in {CLEAN}')
if not list(ZONES.glob('part-*')):
    sys.exit(f'ERROR: no zone TSV part files found in {ZONES}')

# Match the column layout used by the main project script.
schema = StructType([
    StructField('pickup_ts', StringType()), StructField('hr', IntegerType()),
    StructField('dow', IntegerType()), StructField('mon', IntegerType()),
    StructField('pu', IntegerType()), StructField('dloc', IntegerType()),
    StructField('pay', IntegerType()), StructField('pax', IntegerType()),
    StructField('dist', DoubleType()), StructField('dur', DoubleType()),
    StructField('fare', DoubleType()), StructField('tip', DoubleType()),
    StructField('tolls', DoubleType()), StructField('total', DoubleType())
])

spark = (SparkSession.builder.master('local[*]').appName('BD_Taxi_Charts_After_Correlation')
         .config('spark.driver.memory', os.environ.get('SPARK_DRIVER_MEMORY', '6g'))
         .config('spark.sql.shuffle.partitions', '48')
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.ui.showConsoleProgress', 'false').getOrCreate())
spark.sparkContext.setLogLevel('ERROR')

def read_zones():
    files = sorted(ZONES.glob('part-*'))
    z = pd.concat([pd.read_csv(f, sep='\t', header=None,
                 names=['zid', 'borough', 'zone', 'svc']) for f in files], ignore_index=True)
    z['zid'] = pd.to_numeric(z['zid'], errors='coerce')
    z = z.dropna(subset=['zid']).drop_duplicates('zid')
    z['zid'] = z['zid'].astype(int)
    return z.fillna('Unknown')

zones_pd = read_zones()
zones = spark.createDataFrame(zones_pd)
df = spark.read.schema(schema).csv(str(CLEAN)).cache()
print(f'Loaded {df.count():,} cleaned taxi records.')

DOW = {1:'Sun', 2:'Mon', 3:'Tue', 4:'Wed', 5:'Thu', 6:'Fri', 7:'Sat'}
PAY = {1:'Credit card', 2:'Cash', 3:'No charge', 4:'Dispute'}

# Rebuild all datasets required by the notebook's chart cells.
hourly = (df.groupBy('hr').agg(F.count('*').alias('trips'), F.sum('total').alias('revenue'),
          F.avg('fare').alias('avg_fare')).orderBy('hr').toPandas())
daytype = (df.withColumn('daytype', F.when(F.col('dow').isin(1,7), 'Weekend').otherwise('Weekday'))
           .groupBy('daytype','hr').agg(F.count('*').alias('trips')).toPandas())
dow = df.groupBy('dow').agg(F.count('*').alias('trips')).orderBy('dow').toPandas()
dow['day'] = dow['dow'].map(DOW)
monthly = df.groupBy('mon').agg(F.sum('total').alias('revenue')).orderBy('mon').toPandas()
daily = (df.groupBy(F.to_date('pickup_ts').alias('day')).agg(F.sum('total').alias('revenue'))
         .withColumn('revenue_ma7', F.avg('revenue').over(Window.orderBy('day').rowsBetween(-6,0)))
         .orderBy('day').toPandas())
payment = (df.groupBy('pay').agg(F.sum('total').alias('revenue'), F.sum('tip').alias('tips'),
           F.sum('fare').alias('fares')).orderBy('pay').toPandas())
payment['method'] = payment['pay'].map(PAY).fillna(payment['pay'].astype(str))
payment['tip_pct_of_fare'] = np.where(payment['fares'] != 0, payment['tips']/payment['fares']*100, 0)
top_pickup = (df.groupBy('pu').agg(F.count('*').alias('trips'))
              .join(F.broadcast(zones), F.col('pu') == F.col('zid'))
              .select('zone','trips').orderBy(F.desc('trips')).limit(10).toPandas())
borough = (df.join(F.broadcast(zones), F.col('pu') == F.col('zid')).groupBy('borough')
           .agg(F.sum('total').alias('revenue')).orderBy(F.desc('revenue')).toPandas())
band_expr = (F.when(F.col('dist') < 1, '0-1 mi').when(F.col('dist') < 3, '1-3 mi')
             .when(F.col('dist') < 5, '3-5 mi').when(F.col('dist') < 10, '5-10 mi')
             .when(F.col('dist') < 20, '10-20 mi').otherwise('20+ mi'))
bands = (df.withColumn('band', band_expr).groupBy('band')
         .agg(F.avg('fare').alias('avg_fare'), F.avg('tip').alias('avg_tip')).toPandas())
order = ['0-1 mi','1-3 mi','3-5 mi','5-10 mi','10-20 mi','20+ mi']
bands['band'] = pd.Categorical(bands['band'], order, ordered=True)
bands = bands.sort_values('band')
heat = (df.groupBy('dow','hr').count().toPandas().pivot(index='dow', columns='hr', values='count')
        .reindex([2,3,4,5,6,7,1]))
heat.index = [DOW[i] for i in heat.index]
speed = (df.groupBy('hr').agg(F.avg(F.col('dist')/(F.col('dur')/60.0)).alias('avg_speed_mph'))
         .orderBy('hr').toPandas())

# ML model chart inputs: reuse prior CSV exports if present; otherwise train the
# same two models on a deterministic sample as in the main notebook.
results_dir = BASE / 'output' / 'results'
ml_csv = results_dir / 'ml_regression.csv'
fi_csv = results_dir / 'feature_importance.csv'
if ml_csv.exists() and fi_csv.exists():
    ml = pd.read_csv(ml_csv)
    feature_importance = pd.read_csv(fi_csv)
else:
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import LinearRegression, RandomForestRegressor
    from pyspark.ml.evaluation import RegressionEvaluator
    count = df.count()
    sample = df.select('fare','dist','dur','hr','dow','pax','tip').sample(False, min(1.0, 600000/count), seed=42).cache()
    features = ['dist','dur','hr','dow','pax']
    assembled = VectorAssembler(inputCols=features, outputCol='features').transform(sample)
    train, test = assembled.randomSplit([0.8,0.2], seed=42)
    model_specs = [
        ('Linear Regression', LinearRegression(featuresCol='features', labelCol='fare')),
        ('Random Forest', RandomForestRegressor(featuresCol='features', labelCol='fare', numTrees=30, maxDepth=8, seed=42))]
    ml_rows, rf_model = [], None
    for label, estimator in model_specs:
        fitted = estimator.fit(train)
        pred = fitted.transform(test)
        ml_rows.append({'model':label,
            'rmse':RegressionEvaluator(labelCol='fare', predictionCol='prediction', metricName='rmse').evaluate(pred)})
        if label == 'Random Forest':
            rf_model = fitted
    ml = pd.DataFrame(ml_rows)
    feature_importance = pd.DataFrame({'feature':features,
        'importance':rf_model.featureImportances.toArray()}).sort_values('importance', ascending=False)

# Each chart gets a fresh Figure/Axes. This avoids shared date/category converters
# and avoids plt.show(), which is not supported by WSL's non-interactive backend.
plt.rcParams.update({'axes.grid':True, 'grid.alpha':0.25, 'font.size':10})
made = []
def finish(fig, filename):
    fig.tight_layout()
    path = CHARTS / filename
    fig.savefig(path, dpi=160, bbox_inches='tight')
    plt.close(fig)
    made.append(path)
    print('Saved:', path)

# 01 Trips per hour
fig, ax = plt.subplots(figsize=(10,5)); ax.bar(hourly.hr, hourly.trips)
ax.set(title='Taxi trips by pickup hour', xlabel='Hour of day', ylabel='Trips'); ax.set_xticks(range(24)); finish(fig,'01_trips_by_hour.png')

# 02 Revenue and average fare by hour
fig, ax1 = plt.subplots(figsize=(10,5)); ax1.bar(hourly.hr, hourly.revenue/1e6, alpha=.8)
ax1.set(xlabel='Hour of day', ylabel='Revenue (million $)', title='Revenue and average fare by hour'); ax1.set_xticks(range(24))
ax2 = ax1.twinx(); ax2.plot(hourly.hr, hourly.avg_fare, marker='o'); ax2.set_ylabel('Average fare ($)'); ax2.grid(False)
finish(fig,'02_revenue_by_hour.png')

# 03 Weekday vs weekend demand
p = daytype.pivot(index='hr', columns='daytype', values='trips').fillna(0)
for col, divisor in [('Weekday',5),('Weekend',2)]:
    if col in p: p[col] = p[col]/divisor
fig, ax = plt.subplots(figsize=(10,5))
for col in p.columns: ax.plot(p.index, p[col], marker='o', label=col)
ax.set(title='Weekday vs weekend demand (average trips per day)', xlabel='Hour', ylabel='Trips'); ax.set_xticks(range(24)); ax.legend(); finish(fig,'03_weekday_vs_weekend.png')

# 04 Trips by day of week
order_days = [2,3,4,5,6,7,1]; d = dow.set_index('dow').reindex(order_days)
fig, ax = plt.subplots(figsize=(9,5)); ax.bar(d['day'], d['trips']); ax.set(title='Trips by day of week', ylabel='Trips'); finish(fig,'04_trips_by_dow.png')

# 05 Monthly revenue
fig, ax = plt.subplots(figsize=(8,5)); ax.bar(monthly['mon'].astype(str), monthly['revenue']/1e6)
ax.set(title='Monthly revenue', xlabel='Month', ylabel='Revenue (million $)'); finish(fig,'05_monthly_revenue.png')

# 06 Daily revenue and seven-day moving average. Explicit date axis prevents
# mixing a categorical converter left over from a previous chart.
daily['day'] = pd.to_datetime(daily['day'], errors='coerce'); daily = daily.dropna(subset=['day']).sort_values('day')
fig, ax = plt.subplots(figsize=(11,5)); x = mdates.date2num(daily['day'].dt.to_pydatetime())
ax.plot_date(x, daily['revenue']/1e3, '-', alpha=.45, label='Daily revenue')
ax.plot_date(x, daily['revenue_ma7']/1e3, '-', linewidth=2, label='7-day average')
ax.xaxis_date(); ax.xaxis.set_major_locator(mdates.AutoDateLocator()); ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(ax.xaxis.get_major_locator()))
ax.set(title='Daily revenue trend', ylabel='Revenue (thousand $)'); ax.legend(); finish(fig,'06_daily_revenue.png')

# 07 Payment type revenue share and tip percentage
fig, axes = plt.subplots(1,2,figsize=(12,5));
if payment['revenue'].sum() > 0: axes[0].pie(payment['revenue'], labels=payment['method'], autopct='%1.1f%%', startangle=90)
axes[0].set_title('Revenue share by payment type'); axes[1].bar(payment['method'], payment['tip_pct_of_fare']); axes[1].set_title('Tip as % of fare'); axes[1].set_ylabel('%')
finish(fig,'07_payment_types.png')

# 08 Top pickup zones
fig, ax = plt.subplots(figsize=(10,6)); t = top_pickup.iloc[::-1]; ax.barh(t['zone'], t['trips']); ax.set(title='Top 10 pickup zones', xlabel='Trips'); finish(fig,'08_top_pickup_zones.png')

# 09 Borough revenue
fig, ax = plt.subplots(figsize=(9,5)); ax.bar(borough['borough'], borough['revenue']/1e6); ax.set(title='Revenue by pickup borough', ylabel='Revenue (million $)'); ax.tick_params(axis='x', rotation=25); finish(fig,'09_borough_revenue.png')

# 10 Distance bands
fig, axes = plt.subplots(1,2,figsize=(12,5)); axes[0].bar(bands['band'].astype(str), bands['avg_fare']); axes[0].set(title='Average fare by distance band', ylabel='$')
axes[1].bar(bands['band'].astype(str), bands['avg_tip']); axes[1].set(title='Average tip by distance band', ylabel='$'); finish(fig,'10_distance_bands.png')

# 11 Demand heatmap
fig, ax = plt.subplots(figsize=(12,5)); im = ax.imshow(heat.fillna(0).values, aspect='auto', cmap='YlOrRd')
ax.set_xticks(range(24)); ax.set_xticklabels(range(24)); ax.set_yticks(range(len(heat.index))); ax.set_yticklabels(heat.index); ax.set(title='Demand heatmap: day of week x hour', xlabel='Hour')
fig.colorbar(im, ax=ax, label='Trips'); finish(fig,'11_heatmap.png')

# 12 Average speed by hour
fig, ax = plt.subplots(figsize=(10,5)); ax.plot(speed['hr'], speed['avg_speed_mph'], marker='o')
ax.set(title='Average trip speed by hour', xlabel='Hour', ylabel='mph'); ax.set_xticks(range(24)); finish(fig,'12_speed_by_hour.png')

# 13 ML comparison and feature importance
fig, axes = plt.subplots(1,2,figsize=(12,5)); axes[0].bar(ml['model'], ml['rmse']); axes[0].set_title('Fare prediction error (RMSE, lower is better)')
fi = feature_importance.iloc[::-1]; axes[1].barh(fi['feature'], fi['importance']); axes[1].set_title('Random Forest feature importance'); finish(fig,'13_ml_results.png')

# 14 Benchmark chart is only possible if the main script had already exported
# its measured benchmark table. Do not invent missing Hadoop/Pig timings.
bench_csv = results_dir / 'benchmark.csv'
if bench_csv.exists():
    bench = pd.read_csv(bench_csv)
    ax = bench.set_index('Tool')[['Task 1: hourly (s)','Task 2: top zones (s)']].plot(kind='bar', figsize=(9,5))
    fig = ax.get_figure(); ax.set_title('Execution time: MapReduce vs Pig vs Spark'); ax.set_ylabel('Seconds (lower is better)'); ax.tick_params(axis='x', rotation=0)
    finish(fig,'14_performance.png')
else:
    print('NOTE: 14_performance.png not generated: benchmark.csv was not exported before the earlier script stopped. No timing values have been fabricated.')

# HTML gallery makes all generated charts easy to view together in a browser.
gallery = ['<!doctype html><html><head><meta charset="utf-8"><title>NYC Taxi Analytics Charts</title>',
           '<style>body{font-family:Arial,sans-serif;margin:24px;background:#f7f7f7}h1{margin-bottom:8px}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(440px,1fr));gap:18px}.card{background:white;padding:12px;border-radius:8px;box-shadow:0 1px 5px #ccc}.card img{width:100%;height:auto}.card h2{font-size:17px}</style></head><body>',
           '<h1>NYC Taxi Analytics — Charts</h1><p>Generated from the cleaned project data.</p><div class="grid">']
for path in made:
    gallery.append(f'<div class="card"><h2>{path.stem}</h2><a href="{path.name}"><img src="{path.name}" alt="{path.stem}"></a></div>')
gallery.append('</div></body></html>')
html_path = CHARTS / 'index.html'
html_path.write_text('\n'.join(gallery), encoding='utf-8')
print(f'\nDONE: {len(made)} chart(s) saved in {CHARTS}')
print('Open the full chart gallery from WSL with:')
print(f'explorer.exe "$(wslpath -w {html_path})"')

spark.stop()
